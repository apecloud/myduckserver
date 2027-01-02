// Copyright 2024-2025 ApeCloud, Ltd.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package backend

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/apecloud/myduckserver/catalog"
	"github.com/apecloud/myduckserver/mycontext"
	sqle "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/server"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/vitess/go/mysql"
	"github.com/dolthub/vitess/go/sqltypes"
	querypb "github.com/dolthub/vitess/go/vt/proto/query"
	"github.com/dolthub/vitess/go/vt/sqlparser"
	"github.com/sirupsen/logrus"
)

type MyHandler struct {
	*server.Handler
	provider     *catalog.DatabaseProvider
	engine       *sqle.Engine
	newContext   func(context.Context, *mysql.Conn, string) (*sql.Context, error)
	readOnly     bool
	queryTimeout time.Duration
}

func (h *MyHandler) ConnectionClosed(c *mysql.Conn) {
	var expectedConn *stdsql.Conn
	var expectedTx *stdsql.Tx
	if h != nil && h.provider != nil && h.provider.Pool() != nil && c != nil {
		expectedConn, expectedTx = h.provider.Pool().GetTxnBindingForRelease(c.ConnectionID)
	}
	// Let GMS remove the session first. Its LifecycleAwareSession callback
	// (SessionEnd) must still see the generic pool connection while it rolls back
	// a logical autocommit transaction and performs any same-connection cleanup;
	// closing the pool entry first could make that cleanup acquire and strand a
	// replacement connection. The final pool close then retires the exact entry.
	if h != nil && h.Handler != nil {
		h.Handler.ConnectionClosed(c)
	}
	if h != nil && h.provider != nil && h.provider.Pool() != nil && c != nil && expectedConn != nil {
		pool := h.provider.Pool()
		if expectedTx != nil {
			// First honor the complete pair. If SessionEnd already removed the old
			// transaction, the nil-transaction binding close below may retire the
			// generic connection, but only if it is still idle and identical.
			_ = pool.CloseConnIfBinding(c.ConnectionID, expectedConn, expectedTx)
			_ = pool.CloseConnIfBinding(c.ConnectionID, expectedConn, nil)
		} else {
			// The nil transaction is part of the identity check. A replacement
			// transaction admitted after the initial snapshot therefore blocks this
			// close instead of being rolled back by an unconditional connection close.
			_ = pool.CloseConnIfBinding(c.ConnectionID, expectedConn, nil)
		}
	}
}

func (h *MyHandler) ComInitDB(c *mysql.Conn, schemaName string) error {
	ctx := mycontext.WithFrontendQuery(context.Background())
	_, err := h.provider.Pool().GetConnForSchema(ctx, c.ConnectionID, schemaName)
	if err != nil {
		return err
	}
	return h.Handler.ComInitDB(c, schemaName)
}

func wrapResultCallback(callback mysql.ResultSpoolFn, modifiers ...ResultModifier) mysql.ResultSpoolFn {
	return func(res *sqltypes.Result, more bool) error {
		// Apply all modifiers in sequence
		result := res
		for _, modifier := range modifiers {
			result = modifier(result)
		}
		return callback(result, more)
	}
}

func auditResultCallback(ctx context.Context, audit *QueryAudit, callback mysql.ResultSpoolFn, modifiers ...ResultModifier) mysql.ResultSpoolFn {
	return wrapResultCallback(func(res *sqltypes.Result, more bool) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := callback(res, more); err != nil {
			return err
		}
		audit.AddRows(len(res.Rows))
		return nil
	}, modifiers...)
}

func (h *MyHandler) ComMultiQuery(
	ctx context.Context,
	c *mysql.Conn,
	query string,
	callback mysql.ResultSpoolFn,
) (rest string, returnErr error) {
	if err := h.rejectSensitiveSQL(query); err != nil {
		return "", err
	}
	ctx = mycontext.WithFrontendQuery(ctx)
	audit := NewQueryAudit(c, "mysql", catalog.RedactSensitiveSQL(query))
	defer func() {
		audit.Complete(returnErr)
	}()

	if returnErr = h.rejectReadOnly(query); returnErr != nil {
		return "", returnErr
	}
	ctx, finish := h.queryContext(ctx, &returnErr)
	defer func() {
		finish()
		// Vitess continues executing a non-empty remainder even after it
		// writes an error packet for the timed-out statement.
		if ctx.Err() == context.DeadlineExceeded {
			rest = ""
		}
	}()
	finishDDL, err := h.beginMySQLDDL(ctx, c, query, nil, true)
	if err != nil {
		return query, err
	}
	if finishDDL != nil {
		defer func() {
			returnErr = finishDDL(returnErr)
		}()
	}

	var modifiers []ResultModifier
	query, modifiers = applyRequestModifiers(query, defaultRequestModifiers)

	called := false
	cb := auditResultCallback(ctx, audit, func(res *sqltypes.Result, more bool) error {
		called = true
		return callback(res, more)
	}, modifiers...)
	rest, returnErr = h.Handler.ComMultiQuery(ctx, c, query, cb)
	if returnErr != nil && !called && shouldIgnoreFailedView(query, isReplicaLoadingSnapshot()) {
		logrus.WithError(returnErr).Warn("skipping CREATE VIEW during replica snapshot")
		returnErr = cb(&sqltypes.Result{}, false)
	}
	return rest, returnErr
}

// Naive query rewriting. This is just a temporary solution
// and should be replaced with a more robust implementation.
func (h *MyHandler) ComQuery(
	ctx context.Context,
	c *mysql.Conn,
	query string,
	callback mysql.ResultSpoolFn,
) (returnErr error) {
	if err := h.rejectSensitiveSQL(query); err != nil {
		return err
	}
	ctx = mycontext.WithFrontendQuery(ctx)
	audit := NewQueryAudit(c, "mysql", catalog.RedactSensitiveSQL(query))
	defer func() {
		audit.Complete(returnErr)
	}()

	if returnErr = h.rejectReadOnly(query); returnErr != nil {
		return returnErr
	}
	ctx, finish := h.queryContext(ctx, &returnErr)
	defer finish()
	finishDDL, err := h.beginMySQLDDL(ctx, c, query, nil, false)
	if err != nil {
		return err
	}
	if finishDDL != nil {
		defer func() {
			returnErr = finishDDL(returnErr)
		}()
	}

	var modifiers []ResultModifier
	query, modifiers = applyRequestModifiers(query, defaultRequestModifiers)

	called := false
	cb := auditResultCallback(ctx, audit, func(res *sqltypes.Result, more bool) error {
		called = true
		return callback(res, more)
	}, modifiers...)
	returnErr = h.Handler.ComQuery(ctx, c, query, cb)
	if returnErr != nil && !called && shouldIgnoreFailedView(query, isReplicaLoadingSnapshot()) {
		logrus.WithError(returnErr).Warn("skipping CREATE VIEW during replica snapshot")
		returnErr = cb(&sqltypes.Result{}, false)
	}
	return returnErr
}

func (h *MyHandler) ComStmtExecute(ctx context.Context, c *mysql.Conn, prepare *mysql.PrepareData, callback func(*sqltypes.Result) error) (returnErr error) {
	query := ""
	if prepare != nil {
		query = prepare.PrepareStmt
	}
	if err := h.rejectSensitiveSQL(query); err != nil {
		return err
	}
	ctx = mycontext.WithFrontendQuery(ctx)
	if returnErr = h.rejectReadOnly(query); returnErr != nil {
		return returnErr
	}
	audit := NewQueryAudit(c, "mysql", catalog.RedactSensitiveSQL(query))
	defer func() {
		audit.Complete(returnErr)
	}()
	ctx, finish := h.queryContext(ctx, &returnErr)
	defer finish()
	finishDDL, err := h.beginMySQLDDL(ctx, c, query, nil, false)
	if err != nil {
		return err
	}
	if finishDDL != nil {
		defer func() {
			returnErr = finishDDL(returnErr)
		}()
	}

	returnErr = h.Handler.ComStmtExecute(ctx, c, prepare, func(res *sqltypes.Result) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := callback(res); err != nil {
			return err
		}
		audit.AddRows(len(res.Rows))
		return nil
	})
	return returnErr
}

func (h *MyHandler) ComPrepare(ctx context.Context, c *mysql.Conn, query string, prepare *mysql.PrepareData) ([]*querypb.Field, error) {
	if err := h.rejectSensitiveSQL(query); err != nil {
		return nil, err
	}
	ctx = mycontext.WithFrontendQuery(ctx)
	if err := h.rejectReadOnly(query); err != nil {
		return nil, err
	}
	return h.Handler.ComPrepare(ctx, c, query, prepare)
}

func (h *MyHandler) ComPrepareParsed(ctx context.Context, c *mysql.Conn, query string, parsed sqlparser.Statement, prepare *mysql.PrepareData) (mysql.ParsedQuery, []*querypb.Field, error) {
	if err := h.rejectSensitiveSQL(query); err != nil {
		return nil, nil, err
	}
	ctx = mycontext.WithFrontendQuery(ctx)
	if err := h.rejectReadOnly(query); err != nil {
		return nil, nil, err
	}
	return h.Handler.ComPrepareParsed(ctx, c, query, parsed, prepare)
}

func (h *MyHandler) ComBind(ctx context.Context, c *mysql.Conn, query string, parsedQuery mysql.ParsedQuery, prepare *mysql.PrepareData) (mysql.BoundQuery, []*querypb.Field, error) {
	if err := h.rejectSensitiveSQL(query); err != nil {
		return nil, nil, err
	}
	ctx = mycontext.WithFrontendQuery(ctx)
	if err := h.rejectReadOnly(query); err != nil {
		return nil, nil, err
	}
	return h.Handler.ComBind(ctx, c, query, parsedQuery, prepare)
}

func (h *MyHandler) ComExecuteBound(ctx context.Context, c *mysql.Conn, query string, boundQuery mysql.BoundQuery, callback mysql.ResultSpoolFn) (returnErr error) {
	if err := h.rejectSensitiveSQL(query); err != nil {
		return err
	}
	ctx = mycontext.WithFrontendQuery(ctx)
	audit := NewQueryAudit(c, "mysql", catalog.RedactSensitiveSQL(query))
	defer func() {
		audit.Complete(returnErr)
	}()
	if returnErr = h.rejectReadOnly(query); returnErr != nil {
		return returnErr
	}
	ctx, finish := h.queryContext(ctx, &returnErr)
	defer finish()
	finishDDL, err := h.beginMySQLDDL(ctx, c, query, nil, false)
	if err != nil {
		return err
	}
	if finishDDL != nil {
		defer func() {
			returnErr = finishDDL(returnErr)
		}()
	}
	returnErr = h.Handler.ComExecuteBound(ctx, c, query, boundQuery, auditResultCallback(ctx, audit, callback))
	return returnErr
}

func (h *MyHandler) ComParsedQuery(ctx context.Context, c *mysql.Conn, query string, parsed sqlparser.Statement, callback mysql.ResultSpoolFn) (returnErr error) {
	if err := h.rejectSensitiveSQL(query); err != nil {
		return err
	}
	ctx = mycontext.WithFrontendQuery(ctx)
	audit := NewQueryAudit(c, "mysql", catalog.RedactSensitiveSQL(query))
	defer func() {
		audit.Complete(returnErr)
	}()
	if returnErr = h.rejectReadOnly(query); returnErr != nil {
		return returnErr
	}
	ctx, finish := h.queryContext(ctx, &returnErr)
	defer finish()
	finishDDL, err := h.beginMySQLDDL(ctx, c, query, parsed, false)
	if err != nil {
		return err
	}
	if finishDDL != nil {
		defer func() {
			returnErr = finishDDL(returnErr)
		}()
	}
	returnErr = h.Handler.ComParsedQuery(ctx, c, query, parsed, auditResultCallback(ctx, audit, callback))
	return returnErr
}

func (h *MyHandler) beginMySQLDDL(
	ctx context.Context,
	c *mysql.Conn,
	query string,
	parsed sqlparser.Statement,
	multi bool,
) (func(error) error, error) {
	if h.newContext == nil || h.engine == nil {
		return nil, nil
	}

	sqlCtx, err := h.newContext(ctx, c, query)
	if err != nil {
		return nil, err
	}
	if parsed == nil {
		parsed, _, _, err = h.engine.Parser.Parse(sqlCtx, query, multi)
		if err != nil {
			// The normal query path owns parse errors. Without a parsed DDL node,
			// there is no safe statement classification for an implicit commit.
			return nil, nil
		}
	}

	switch parsed.(type) {
	case *sqlparser.DDL, *sqlparser.DBDDL:
	default:
		return nil, nil
	}

	tx := sqlCtx.GetTransaction()
	sess, ok := sqlCtx.Session.(sql.TransactionSession)
	if !ok {
		return nil, nil
	}
	if tx != nil {
		if err := sess.CommitTransaction(sqlCtx, tx); err != nil {
			return nil, err
		}
		sqlCtx.SetTransaction(nil)
		sqlCtx.SetIgnoreAutoCommit(false)
	}

	backendSession, _ := sqlCtx.Session.(*Session)
	if backendSession != nil {
		backendSession.mysqlImplicitDDL.Store(true)
	}
	return func(queryErr error) error {
		if backendSession != nil {
			backendSession.mysqlImplicitDDL.Store(false)
		}

		ddlTx := sqlCtx.GetTransaction()
		if ddlTx == nil {
			return queryErr
		}
		var txErr error
		if queryErr == nil {
			txErr = sess.CommitTransaction(sqlCtx, ddlTx)
		} else {
			txErr = sess.Rollback(sqlCtx, ddlTx)
		}
		sqlCtx.SetTransaction(nil)
		sqlCtx.SetIgnoreAutoCommit(false)
		return errors.Join(queryErr, txErr)
	}, nil
}

// Keep sensitive text out of the audit path, including SQL-level PREPARE
// and EXECUTE, which are also rejected by the read-only gate.
func (h *MyHandler) rejectSensitiveSQL(query string) error {
	err := catalog.RejectSensitiveSQL(query)
	if err != nil && h.readOnly {
		return sql.ErrReadOnly.New()
	}
	return err
}

func (h *MyHandler) rejectReadOnly(query string) error {
	if h.readOnly {
		return catalog.ValidateReadOnlySQL(query, catalog.DialectMySQL)
	}
	return nil
}

// GMS can cast a driver interruption to a generic SQL error. Check the
// original deadline after it finishes spooling and closes the iterator.
// Vitess sends 3024 before the first result batch and closes an already
// started result stream on error.
func (h *MyHandler) queryContext(ctx context.Context, result *error) (context.Context, func()) {
	if h.queryTimeout <= 0 {
		return ctx, func() {}
	}
	ctx, cancel := context.WithTimeout(ctx, h.queryTimeout)
	return ctx, func() {
		if ctx.Err() == context.DeadlineExceeded {
			*result = mysql.NewSQLError(mysql.ERQueryTimeout, mysql.SSUnknownSQLState, "Query execution was interrupted, maximum statement execution time exceeded")
		}
		cancel()
	}
}

func isReplicaLoadingSnapshot() bool {
	_, vv, ok := sql.SystemVariables.GetGlobal("replica_is_loading_snapshot")
	if !ok {
		return false
	}
	switch v := vv.(type) {
	case int8:
		return v != 0
	case bool:
		return v
	default:
		return false
	}
}

func WrapHandler(
	provider *catalog.DatabaseProvider,
	engine *sqle.Engine,
	newContext func(context.Context, *mysql.Conn, string) (*sql.Context, error),
	readOnly bool,
	queryTimeout time.Duration,
) server.HandlerWrapper {
	return func(h mysql.Handler) (mysql.Handler, error) {
		handler, ok := h.(*server.Handler)
		if !ok {
			return nil, fmt.Errorf("expected *server.Handler, got %T", h)
		}

		return &MyHandler{
			Handler:      handler,
			provider:     provider,
			engine:       engine,
			newContext:   newContext,
			readOnly:     readOnly,
			queryTimeout: queryTimeout,
		}, nil
	}
}

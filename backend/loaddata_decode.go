package backend

import (
	"bufio"
	"bytes"
	"fmt"
	"io"

	"github.com/dolthub/go-mysql-server/sql/plan"
)

// read_csv uses DuckDB's default max_line_size (CSVReaderOptions::max_line_size_default).
const loadDataMaxLineSize = 2_000_000

// decodeLoadData converts MySQL backslash-escaped records into CSV. Retain at
// most one field so NULL recognition and enclosure handling work across reads.
func decodeLoadData(src io.Reader, dst io.Writer, load *plan.LoadData, maxFieldSize, columns int) error {
	in := bufio.NewReaderSize(src, 64*1024)
	out := bufio.NewWriterSize(dst, 64*1024)
	sep := load.FieldsTerminatedBy[0]
	line := load.LinesTerminatedBy
	enclosure := load.FieldsEnclosedBy
	ignore := load.IgnoreNum

	if sep == '\t' && line == "\n" && enclosure == "" && ignore == 0 {
		var err error
		in, err = encodePlainTSV(in, out, maxFieldSize, columns)
		if err != nil || in == nil {
			return err
		}
	}

	fieldNumber, rowBytes := 1, 0
	var field []byte
	var quoted, enclosed, escapedNull, pending bool
	writeField := func(delimiter byte) error {
		if ignore == 0 {
			value := field
			if enclosed {
				value = value[1:] // discard the opening enclosure after finding its mate
			}
			if (escapedNull && len(value) == 1) || (enclosure != "" && !enclosed && string(value) == "NULL") {
				rowBytes += len("NULL")
				out.WriteString("NULL")
			} else {
				rowBytes += len(value) + 2
				out.WriteByte('"')
				for {
					i := bytes.IndexByte(value, '"')
					if i < 0 {
						break
					}
					rowBytes++ // doubled quote
					out.Write(value[:i+1])
					out.WriteByte('"')
					value = value[i+1:]
				}
				out.Write(value)
				out.WriteByte('"')
			}
			if rowBytes > loadDataMaxLineSize {
				return fmt.Errorf("LOAD DATA row exceeds max_line_size (%d bytes)", loadDataMaxLineSize)
			}
			// Pad short rows here so the parallel scanner can accept quoted newlines.
			if delimiter == '\n' {
				for fieldNumber < columns {
					out.WriteString(",NULL")
					fieldNumber++
				}
				fieldNumber, rowBytes = 1, 0
			} else {
				rowBytes++ // delimiter
				fieldNumber++
			}
			// bufio.Writer retains the first write error.
			if err := out.WriteByte(delimiter); err != nil {
				return err
			}
		} else if delimiter == '\n' {
			ignore--
		}
		field = field[:0]
		quoted, enclosed, escapedNull = false, false, false
		pending = delimiter == ','
		return nil
	}

	for {
		c, err := in.ReadByte()
		if err == io.EOF {
			if pending {
				if err := writeField('\n'); err != nil {
					return err
				}
			}
			return out.Flush()
		}
		if err != nil {
			return err
		}
		pending = true
		isQuote := len(enclosure) != 0 && c == enclosure[0]
		switch {
		case isQuote && len(field) == 0:
			quoted = true
		case c == '\\' && enclosure != `\`:
			escaped, err := in.ReadByte()
			if err != nil && err != io.EOF {
				return err
			}
			if err == nil {
				c = escaped
				switch escaped {
				case '0':
					c = 0
				case 'b':
					c = '\b'
				case 'n':
					c = '\n'
				case 'r':
					c = '\r'
				case 't':
					c = '\t'
				case 'Z':
					c = 26
				case 'N':
					escapedNull = true
				}
			}
		case isQuote && (quoted || c == '\\'):
			next, err := in.Peek(1)
			if err != nil && err != io.EOF {
				return err
			}
			if len(next) > 0 && next[0] == c {
				in.Discard(1)
			} else if quoted {
				// Only a following delimiter or EOF closes an enclosure.
				end := err == io.EOF
				if len(next) > 0 && next[0] == line[0] {
					suffix, err := in.Peek(len(line))
					if err != nil && err != io.EOF {
						return err
					}
					end = string(suffix) == line
				}
				if end || (len(next) > 0 && next[0] == sep) {
					quoted, enclosed = false, true
					continue
				}
			}
		case !quoted && (c == line[0] || c == sep):
			lineEnd := c == line[0]
			if lineEnd && len(line) == 2 { // CRLF
				next, err := in.Peek(1)
				if err != nil && err != io.EOF {
					return err
				}
				lineEnd = len(next) == 1 && next[0] == line[1]
			}
			if lineEnd {
				in.Discard(len(line) - 1)
				if err := writeField('\n'); err != nil {
					return err
				}
				continue
			}
			if c == sep {
				if err := writeField(','); err != nil {
					return err
				}
				continue
			}
		}
		if len(field) == cap(field) {
			if len(field) == maxFieldSize {
				return fmt.Errorf("LOAD DATA field exceeds max_line_size (%d bytes)", maxFieldSize)
			}
			expanded := make([]byte, len(field), min(maxFieldSize, max(64, 2*cap(field))))
			copy(expanded, field)
			field = expanded
		}
		field = append(field, c)
	}
}

// encodePlainTSV handles complete, short records in the default dialect. On
// the first exceptional record, replay its bytes to the general decoder.
func encodePlainTSV(in *bufio.Reader, out *bufio.Writer, maxFieldSize, columns int) (*bufio.Reader, error) {
	for {
		row, err := in.ReadSlice('\n')
		if len(row) == 0 && err == io.EOF {
			return nil, out.Flush()
		}
		if err != nil && err != io.EOF && err != bufio.ErrBufferFull {
			return nil, err
		}
		fields := bytes.Count(row, []byte{'\t'}) + 1
		width := len(row) + 2*fields
		if err != nil || fields != columns || len(row) > maxFieldSize || width > out.Size() ||
			bytes.IndexByte(row, '\\') >= 0 || bytes.IndexByte(row, '"') >= 0 {
			return bufio.NewReaderSize(io.MultiReader(bytes.NewReader(row), in), in.Size()), nil
		}
		if width > out.Available() {
			if err := out.Flush(); err != nil {
				return nil, err
			}
		}
		record := out.AvailableBuffer()
		for field := range bytes.SplitSeq(row[:len(row)-1], []byte{'\t'}) {
			record = append(record, '"')
			record = append(record, field...)
			record = append(record, '"', ',')
		}
		record[len(record)-1] = '\n'
		if _, err := out.Write(record); err != nil {
			return nil, err
		}
	}
}

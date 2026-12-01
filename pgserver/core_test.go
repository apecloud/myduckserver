package pgserver

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSplitSearchPath(t *testing.T) {
	require.Equal(t, []string{`"a,b"`, " c", `"x""y"`, `"x"",y"`},
		splitSearchPath(`"a,b", c,"x""y","x"",y"`))
}

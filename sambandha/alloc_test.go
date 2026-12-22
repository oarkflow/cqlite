package sambandha

import (
	"fmt"
	"math/big"
	"testing"
)

func TestSprintValMatchesFmtSprint(t *testing.T) {
	for _, v := range []any{nil, "text", "", Decimal("12.30"), int64(-42), int(7), true, false, 1.5, []byte{1, 2}} {
		if got, want := sprintVal(v), fmt.Sprint(v); got != want {
			t.Errorf("sprintVal(%#v) = %q, fmt.Sprint = %q", v, got, want)
		}
	}
}

func TestValidDecimalMatchesBigRat(t *testing.T) {
	for _, s := range []string{"0", "250.0", "-1.25", "+3", ".5", "5.", "007", "1e3", "3/2", "abc", "", "-", ".", "1.2.3", " 1", "1 ", "1_000", "0x10"} {
		_, want := new(big.Rat).SetString(s)
		if got := validDecimal(s); got != want {
			t.Errorf("validDecimal(%q) = %v, big.Rat = %v", s, got, want)
		}
	}
}

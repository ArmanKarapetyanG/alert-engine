package series

import (
	"strconv"
	"strings"
)

const minNameDigits = 4

// Name is the name of symbol i of n: Name("SIM/", 0, 1000) is "SIM/0001".
func Name(prefix string, i, n int) string {
	digits := strconv.Itoa(i + 1)
	padding := max(0, nameDigits(n)-len(digits))

	return prefix + strings.Repeat("0", padding) + digits
}

// Index is the inverse of Name; it accepts only the exact form Name produces.
func Index(prefix, name string, n int) (int, bool) {
	digits, ok := strings.CutPrefix(name, prefix)
	if !ok || len(digits) != nameDigits(n) {
		return 0, false
	}

	number := 0
	for _, c := range []byte(digits) {
		if c < '0' || c > '9' || number > n {
			return 0, false
		}
		number = number*10 + int(c-'0')
	}
	if number < 1 || number > n {
		return 0, false
	}

	return number - 1, true
}

func nameDigits(n int) int {
	return max(minNameDigits, len(strconv.Itoa(n)))
}

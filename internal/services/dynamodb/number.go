// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"math/big"
	"regexp"
	"strconv"
	"strings"
)

const maxNumberDigits = 38

var (
	errNumberOverflow  = exprError("Number overflow. Attempting to store a number with magnitude larger than supported range")
	errNumberUnderflow = exprError("Number underflow. Attempting to store a number with magnitude smaller than supported range")
	errNumberPrecision = exprError("Attempting to store more than 38 significant digits in a Number")

	numberSyntax = regexp.MustCompile(`^([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$`)
)

// canonicalNumber checks s against DynamoDB's number range and precision, and
// writes it without an exponent or needless zeros.
func canonicalNumber(s string) (string, error) {
	m := numberSyntax.FindStringSubmatch(s)
	if m == nil || m[2]+m[3] == "" {
		return "", exprErrorf("The parameter cannot be converted to a numeric value: %s", s)
	}
	digits := strings.TrimLeft(m[2]+m[3], "0")
	if digits == "" {
		return "0", nil
	}
	exp := 0
	if m[4] != "" {
		var err error
		if exp, err = strconv.Atoi(m[4]); err != nil {
			if strings.HasPrefix(m[4], "-") {
				return "", errNumberUnderflow
			}
			return "", errNumberOverflow
		}
	}
	// The value is 0.digits x 10^point.
	point := len(digits) - len(m[3]) + exp
	digits = strings.TrimRight(digits, "0")
	switch {
	case point > 126:
		return "", errNumberOverflow
	case point < -129:
		return "", errNumberUnderflow
	case len(digits) > maxNumberDigits:
		return "", errNumberPrecision
	}
	switch {
	case point <= 0:
		digits = "0." + strings.Repeat("0", -point) + digits
	case point >= len(digits):
		digits += strings.Repeat("0", point-len(digits))
	default:
		digits = digits[:point] + "." + digits[point:]
	}
	if m[1] == "-" {
		return "-" + digits, nil
	}
	return digits, nil
}

// addNumbers returns a + b, or a - b if subtract is set.
func addNumbers(a, b string, subtract bool) (*AttributeValue, error) {
	var terms [2]*big.Rat
	for i, s := range []string{a, b} {
		n, err := canonicalNumber(s)
		if err != nil {
			return nil, err
		}
		terms[i], _ = new(big.Rat).SetString(n)
	}
	if subtract {
		terms[1].Neg(terms[1])
	}
	sum := terms[0].Add(terms[0], terms[1])
	places, _ := sum.FloatPrec() // exact, as both terms are finite decimals
	n, err := canonicalNumber(sum.FloatString(places))
	if err != nil {
		return nil, err
	}
	return &AttributeValue{N: &n}, nil
}

// compareNumbers reports false if either is not a number. It accepts numbers
// out of DynamoDB's range, because PutItem stores them.
func compareNumbers(a, b string) (int, bool) {
	ra, okA := new(big.Rat).SetString(a)
	rb, okB := new(big.Rat).SetString(b)
	if !okA || !okB {
		return 0, false
	}
	return ra.Cmp(rb), true
}

package pg

import (
	"database/sql/driver"
	"strconv"
	"strings"
)

// TextArray encodes a Go string slice as a PostgreSQL text[] parameter without
// triggering GORM's IN-clause slice expansion.
type TextArray struct {
	Elements []string
}

func NewTextArray(elements []string) TextArray {
	return TextArray{Elements: elements}
}

func (a TextArray) Value() (driver.Value, error) {
	if len(a.Elements) == 0 {
		return "{}", nil
	}
	var b strings.Builder
	b.WriteByte('{')
	for i, s := range a.Elements {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('"')
		for j := 0; j < len(s); j++ {
			c := s[j]
			if c == '\\' || c == '"' {
				b.WriteByte('\\')
			}
			b.WriteByte(c)
		}
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String(), nil
}

// Int64Array encodes a Go int64 slice as a PostgreSQL bigint[] parameter without
// triggering GORM's IN-clause slice expansion.
type Int64Array struct {
	Elements []int64
}

func NewInt64Array(elements []int64) Int64Array {
	return Int64Array{Elements: elements}
}

func (a Int64Array) Value() (driver.Value, error) {
	if len(a.Elements) == 0 {
		return "{}", nil
	}
	var b strings.Builder
	b.WriteByte('{')
	for i, n := range a.Elements {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatInt(n, 10))
	}
	b.WriteByte('}')
	return b.String(), nil
}

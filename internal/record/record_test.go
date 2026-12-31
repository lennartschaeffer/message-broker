package record

import (
	"bytes"
	"errors"
	"testing"
)

// checks the exact bytes, since logs that were already written have to stay readable
func TestFormat(t *testing.T) {
	got := Append(nil, []byte("hello"))
	want := []byte{0x46, 0xf6, 0xd4, 0x86, 0, 0, 0, 5, 'h', 'e', 'l', 'l', 'o'}
	if !bytes.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestDecodeSeveral(t *testing.T) {
	payloads := []string{"first", "", "third record"}
	var buf []byte
	for _, p := range payloads {
		buf = Append(buf, []byte(p))
	}

	rest := buf
	for i, want := range payloads {
		var got []byte
		var err error
		got, rest, err = Decode(rest)
		if err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
		if string(got) != want {
			t.Errorf("record %d = %q, want %q", i, got, want)
		}
	}
	if len(rest) != 0 {
		t.Errorf("%d bytes left after the last record", len(rest))
	}
}

// like a fetch that was cut at maxBytes, at every possible point in the second record
func TestDecodeCutShort(t *testing.T) {
	first := Append(nil, []byte("first"))
	both := Append(bytes.Clone(first), []byte("second"))

	for n := len(first); n < len(both); n++ {
		payload, rest, err := Decode(both[:n])
		if err != nil || string(payload) != "first" {
			t.Fatalf("cut at %d: first record = %q, %v", n, payload, err)
		}
		if _, _, err := Decode(rest); !errors.Is(err, ErrIncomplete) {
			t.Errorf("cut at %d: err = %v, want ErrIncomplete", n, err)
		}
	}
}

func TestDecodeDamaged(t *testing.T) {
	tests := map[string]struct {
		index int // byte to damage
		want  error
	}{
		"crc":            {0, ErrCorrupt},
		"length smaller": {7, ErrCorrupt}, // 5 becomes 4
		"length larger":  {4, ErrIncomplete},
		"payload":        {HeaderBytes, ErrCorrupt},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			buf := Append(nil, []byte("hello"))
			buf[tt.index] ^= 1
			if _, _, err := Decode(buf); !errors.Is(err, tt.want) {
				t.Errorf("err = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestAppendToPayloadKeepsNextRecord(t *testing.T) {
	buf := Append(Append(nil, []byte("first")), []byte("second"))
	payload, rest, err := Decode(buf)
	if err != nil {
		t.Fatal(err)
	}
	_ = append(payload, "overwrite"...)
	if got, _, err := Decode(rest); err != nil || string(got) != "second" {
		t.Errorf("second record = %q, %v", got, err)
	}
}

package core

import (
	"bytes"
	"testing"
)

func FuzzReadMessage(f *testing.F) {
	// Seeds: valid messages the fuzzer starts mutating from
	for _, m := range []Message{
		{Type: TypeHandshake, ID: "handshake"},
		{Type: TypeGossip, ID: "g-1", Payload: []byte(`{"ttl":5,"data":"aGk="}`)},
	} {
		var buf bytes.Buffer
		WriteMessage(&buf, m)
		f.Add(buf.Bytes())
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		msg, err := ReadMessage(bytes.NewReader(data))
		if err != nil {
			return // rejecting garbage is fine; panicking is not
		}

		// Property: encoding is stable after one round trip
		var b1 bytes.Buffer
		if err := WriteMessage(&b1, msg); err != nil {
			t.Fatalf("decoded message cannot be re-encoded: %v", err)
		}
		msg2, err := ReadMessage(bytes.NewReader(b1.Bytes()))
		if err != nil {
			t.Fatalf("our own output does not decode: %v", err)
		}
		var b2 bytes.Buffer
		WriteMessage(&b2, msg2)
		if !bytes.Equal(b1.Bytes(), b2.Bytes()) {
			t.Fatalf("round trip not stable:\n%q\n%q", b1.Bytes(), b2.Bytes())
		}
	})
}

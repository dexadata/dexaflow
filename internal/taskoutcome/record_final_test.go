package taskoutcome

import "testing"

func TestFinalRecordRoundTrips(t *testing.T) {
	enc, err := FailedWith(1).AsFinal().Encode()
	if err != nil {
		t.Fatal(err)
	}
	if enc != `{"v":1,"outcome":"failed","exit_code":1,"final":true}` {
		t.Errorf("Encode = %s", enc)
	}
	if got, ok := Decode(enc); !ok || !got.Final || got.Outcome != Failed {
		t.Fatalf("Decode(%s) = %+v, %v, want a final failure", enc, got, ok)
	}
}

// An ordinary failure keeps today's bytes, so an older reader is unaffected.
func TestRecordWithoutFinalKeepsItsBytes(t *testing.T) {
	enc, err := FailedWith(1).Encode()
	if err != nil {
		t.Fatal(err)
	}
	if enc != `{"v":1,"outcome":"failed","exit_code":1}` {
		t.Errorf("Encode = %s", enc)
	}
}

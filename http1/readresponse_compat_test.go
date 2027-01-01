package http1_test

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lodgvideon/poseidon-http-client/header"
	"github.com/lodgvideon/poseidon-http-client/http1"
)

func TestReadResponse_FieldLifetime(t *testing.T) {
	// Force a reader refill between the long field and its continuation.
	name := strings.Repeat("X-Az", 2000)
	value := strings.Repeat("b", 8000)
	fold := strings.Repeat("C", 3000)
	wire := &replayConn{script: []byte("HTTP/1.0 000\r\n" +
		name + ": " + value + "\r\n\t" + fold + "\r\n" +
		"X-Foo: first\r\nx-FOO:\t\r\n" +
		"CoNnEcTiOn: Keep-Alive\r\nCoNtEnT-LeNgTh: 0\r\n\r\n")}
	c := http1.NewConn(wire)
	defer c.Close()
	ex := c.NewExchange()
	require.NoError(t, ex.WriteRequest(t.Context(), benchRequestFields(), true))
	code, got, err := ex.ReadResponse(t.Context())
	require.NoError(t, err)
	require.Equal(t, 0, code)
	n, done, err := ex.ReadBodyChunk(make([]byte, 1))
	require.NoError(t, err)
	require.Zero(t, n)
	require.True(t, done)
	require.True(t, ex.KeepAlive())

	wire.script, wire.off = []byte(benchResponse), 0
	next := c.NewExchange()
	require.NoError(t, next.WriteRequest(t.Context(), benchRequestFields(), true))
	_, _, err = next.ReadResponse(t.Context())
	require.NoError(t, err)

	require.Equal(t, []header.Field{
		{Name: []byte(":status"), Value: []byte("0")},
		{Name: []byte(strings.ToLower(name)), Value: []byte(value + " " + fold)},
		{Name: []byte("x-foo"), Value: []byte("first")},
		{Name: []byte("x-foo"), Value: []byte("")},
		{Name: []byte("connection"), Value: []byte("Keep-Alive")},
		{Name: []byte("content-length"), Value: []byte("0")},
	}, got)
	for _, field := range got[1:] {
		assert.Equal(t, len(field.Name), cap(field.Name))
		assert.Equal(t, len(field.Value), cap(field.Value))
	}
}

func TestReadResponse_MixedCaseFraming(t *testing.T) {
	for _, wire := range []string{
		"HTTP/1.1 103 Early Hints\r\ncONNection: Close\r\n\r\n" +
			"HTTP/1.1 200\r\nCOnNection: keep-alive\r\nCONTENT-length: 2\r\n\r\nok",
		"HTTP/1.1 200 OK\r\ncoNTEnt-Length: 9\r\nTrAnSfEr-EnCoDiNg: ChUnKeD\r\n\r\n" +
			"2\r\nok\r\n0\r\nX-Trailer: one\r\n two\r\n\r\n",
	} {
		ex := wireExchange(t, "GET", wire)
		code, got, err := ex.ReadResponse(context.Background())
		require.NoError(t, err)
		require.Equal(t, 200, code)
		require.Len(t, got, 3)
		assert.Equal(t, "ok", drainBody(t, ex))
		assert.False(t, ex.KeepAlive())
	}
}

func TestReadResponse_HeadErrors(t *testing.T) {
	const ok = "HTTP/1.1 200 OK\r\n"
	for _, tc := range []struct {
		wire string
		err  error
		text string
	}{
		{"HTTP/1.1", http1.ErrInvalidStatusLine, `http1: invalid status line: "HTTP/1.1"`},
		{"HTTP/1.1  200 OK", http1.ErrInvalidStatusLine, `http1: invalid status line: bad status code ""`},
		{ok + "X-\xffA: ok", http1.ErrInvalidHeaderBlock,
			`http1: response header "x-\xffa" has an invalid name or a value containing CR, LF or NUL: http1: invalid header block`},
		{ok + "X-Invalid: bad\x00value", http1.ErrInvalidHeaderBlock,
			`http1: response header "x-invalid" has an invalid name or a value containing CR, LF or NUL: http1: invalid header block`},
		{ok + "coNtent-length: 1\r\nCONTENT-LENGTH: 2", http1.ErrInvalidContentLength,
			"http1: conflicting Content-Length 1 and 2: http1: invalid Content-Length"},
	} {
		ex := wireExchange(t, "GET", tc.wire+"\r\n\r\n")
		code, fields, err := ex.ReadResponse(context.Background())
		require.ErrorIs(t, err, tc.err)
		assert.EqualError(t, err, tc.text)
		assert.Zero(t, code)
		assert.Nil(t, fields)
		assert.False(t, ex.KeepAlive())
	}
}

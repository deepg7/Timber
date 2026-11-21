package timber

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
)

// maxMessageSize bounds one framed message. The largest messages are read
// replies, and the broker caps those at 8 MiB of record data, which is
// under 11 MiB once JSON encodes it as base64.
const maxMessageSize = 16 << 20

// WriteMessage writes msg with an empty header.
func WriteMessage(w io.Writer, msg Message) error {
	return WriteFrame(w, Header{}, msg)
}

// ReadMessage reads one framed message and drops its header.
func ReadMessage(r io.Reader) (Message, error) {
	_, msg, err := ReadFrame(r)
	return msg, err
}

// WriteFrame writes one message as a 4-byte big-endian length followed by
// its JSON envelope, which carries h. w must accept the whole buffer in
// one call (net.Conn does).
func WriteFrame(w io.Writer, h Header, msg Message) error {
	inner, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("timber: marshal %T: %w", msg, err)
	}
	body, err := json.Marshal(Envelope{Type: typeName(msg), Header: h, Msg: inner})
	if err != nil {
		return fmt.Errorf("timber: marshal envelope: %w", err)
	}
	if len(body) > maxMessageSize {
		return fmt.Errorf("timber: message of %d bytes exceeds limit %d", len(body), maxMessageSize)
	}
	buf := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(buf, uint32(len(body)))
	copy(buf[4:], body)
	_, err = w.Write(buf)
	return err
}

// ReadFrame reads one framed message and its header, blocking until it
// arrives. A clean close surfaces as io.EOF.
func ReadFrame(r io.Reader) (Header, Message, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return Header{}, nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 || n > maxMessageSize {
		return Header{}, nil, fmt.Errorf("timber: invalid message length %d", n)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return Header{}, nil, err
	}
	var env Envelope
	if err := json.Unmarshal(body, &env); err != nil {
		return Header{}, nil, fmt.Errorf("timber: bad envelope: %w", err)
	}
	newMsg, ok := messageByName[env.Type]
	if !ok {
		return Header{}, nil, fmt.Errorf("timber: unknown message type %q", env.Type)
	}
	msg := newMsg()
	if err := json.Unmarshal(env.Msg, msg); err != nil {
		return Header{}, nil, fmt.Errorf("timber: bad %s payload: %w", env.Type, err)
	}
	return env.Header, msg, nil
}

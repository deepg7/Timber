package timber

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
)

// maxMessageSize bounds one framed message. A record is at most 1 MiB
// (~1.4 MiB as base64 in JSON), and a batch can hold up to MaxRecords of
// them, so the limit must cover a whole default batch of large records,
// not just one. 256 MiB is the worst legal case with headroom.
const maxMessageSize = 256 << 20

// WriteMessage writes one message as a 4-byte big-endian length followed
// by its JSON envelope. w must accept the whole buffer in one call
// (net.Conn does).
func WriteMessage(w io.Writer, msg Message) error {
	inner, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("timber: marshal %T: %w", msg, err)
	}
	body, err := json.Marshal(Envelope{Type: typeName(msg), Msg: inner})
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

// ReadMessage reads one framed message, blocking until it arrives.
// A clean close surfaces as io.EOF.
func ReadMessage(r io.Reader) (Message, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 || n > maxMessageSize {
		return nil, fmt.Errorf("timber: invalid message length %d", n)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	var env Envelope
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, fmt.Errorf("timber: bad envelope: %w", err)
	}
	newMsg, ok := messageByName[env.Type]
	if !ok {
		return nil, fmt.Errorf("timber: unknown message type %q", env.Type)
	}
	msg := newMsg()
	if err := json.Unmarshal(env.Msg, msg); err != nil {
		return nil, fmt.Errorf("timber: bad %s payload: %w", env.Type, err)
	}
	return msg, nil
}

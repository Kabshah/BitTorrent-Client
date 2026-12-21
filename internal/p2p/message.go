package p2p

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"

	"bittorrent/internal/bencode"
)

// MessageID identifies a peer wire message.
type MessageID byte

const (
	MsgChoke         MessageID = 0
	MsgUnchoke       MessageID = 1
	MsgInterested    MessageID = 2
	MsgNotInterested MessageID = 3
	MsgHave          MessageID = 4
	MsgBitfield      MessageID = 5
	MsgRequest       MessageID = 6
	MsgPiece         MessageID = 7
	MsgCancel        MessageID = 8
	MsgExtended      MessageID = 20 // BEP 10 extension protocol
)

// Message is a peer wire protocol message.
type Message struct {
	ID      MessageID
	Payload []byte
}

// Format serializes the message with a 4-byte length prefix.
func (m *Message) Format() []byte {
	if m == nil { // keep-alive
		return make([]byte, 4)
	}
	length := uint32(len(m.Payload) + 1)
	buf := make([]byte, 4+length)
	binary.BigEndian.PutUint32(buf, length)
	buf[4] = byte(m.ID)
	copy(buf[5:], m.Payload)
	return buf
}

// maxMessageLength bounds a single peer message (bitfields of huge
// torrents stay far below this; anything larger is malicious or broken).
const maxMessageLength = 8 << 20

// ReadMessage reads one message from the connection.
// A nil message (zero length) is a keep-alive.
func ReadMessage(conn net.Conn) (*Message, error) {
	lenBuf := make([]byte, 4)
	if _, err := io.ReadFull(conn, lenBuf); err != nil {
		return nil, err
	}
	return readMessageBody(conn, binary.BigEndian.Uint32(lenBuf))
}

// readMessageBody reads the message whose length prefix has already been
// taken off conn. Splitting the read this way lets a caller wait for the
// prefix alone, so a timeout can never leave a message half consumed.
func readMessageBody(conn net.Conn, length uint32) (*Message, error) {
	if length == 0 {
		return nil, nil // keep-alive
	}
	if length > maxMessageLength {
		return nil, fmt.Errorf("message length %d exceeds limit", length)
	}
	msgBuf := make([]byte, length)
	if _, err := io.ReadFull(conn, msgBuf); err != nil {
		return nil, err
	}
	return &Message{
		ID:      MessageID(msgBuf[0]),
		Payload: msgBuf[1:],
	}, nil
}

// RequestPayload builds the payload for a Request/Cancel message.
func RequestPayload(index, begin, length int) []byte {
	payload := make([]byte, 12)
	binary.BigEndian.PutUint32(payload[0:], uint32(index))
	binary.BigEndian.PutUint32(payload[4:], uint32(begin))
	binary.BigEndian.PutUint32(payload[8:], uint32(length))
	return payload
}

// ParseRequest decodes a Request/Cancel payload.
func ParseRequest(payload []byte) (index, begin, length int, err error) {
	if len(payload) != 12 {
		return 0, 0, 0, fmt.Errorf("invalid request payload length %d", len(payload))
	}
	index = int(binary.BigEndian.Uint32(payload[0:]))
	begin = int(binary.BigEndian.Uint32(payload[4:]))
	length = int(binary.BigEndian.Uint32(payload[8:]))
	return index, begin, length, nil
}

// ParsePiece decodes a Piece payload into its index, offset and data.
func ParsePiece(index int, payload []byte) (int, []byte, error) {
	if len(payload) < 8 {
		return 0, nil, fmt.Errorf("piece payload too short: %d", len(payload))
	}
	parsedIndex := int(binary.BigEndian.Uint32(payload[0:]))
	if parsedIndex != index {
		return 0, nil, fmt.Errorf("expected index %d, got %d", index, parsedIndex)
	}
	begin := int(binary.BigEndian.Uint32(payload[4:]))
	return begin, payload[8:], nil
}

// ParseHave decodes a Have payload into a piece index.
func ParseHave(payload []byte) (int, error) {
	if len(payload) != 4 {
		return 0, fmt.Errorf("have payload too short: %d", len(payload))
	}
	return int(binary.BigEndian.Uint32(payload)), nil
}

// ExtendedMessage is a BEP 10 extension message.
type ExtendedMessage struct {
	ExtendedID byte
	Payload    []byte
}

// FormatExtensionHandshake builds a BEP 10 handshake message (extended ID 0).
func FormatExtensionHandshake(dict map[string]interface{}) (*Message, error) {
	dict["e"] = int64(0) // no encryption support
	encoded, err := bencode.Encode(dict)
	if err != nil {
		return nil, err
	}
	payload := make([]byte, 0, 1+len(encoded))
	payload = append(payload, 0) // extended message ID 0 = handshake
	payload = append(payload, encoded...)
	return &Message{ID: MsgExtended, Payload: payload}, nil
}

// FormatExtended builds an extension message with a specific extended ID.
func FormatExtended(extID byte, payload []byte) *Message {
	buf := make([]byte, 0, 1+len(payload))
	buf = append(buf, extID)
	buf = append(buf, payload...)
	return &Message{ID: MsgExtended, Payload: buf}
}

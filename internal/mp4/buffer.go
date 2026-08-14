package mp4

import (
	"bytes"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/aac"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/h265"
	pkgmp4 "github.com/AlexxIT/go2rtc/pkg/mp4"
	"github.com/AlexxIT/go2rtc/pkg/pcm"
	"github.com/pion/rtp"
)

// packet represents a raw RTP packet with metadata
type packet struct {
	timestamp time.Time
	packet    *rtp.Packet
	trackID   byte
	isKey     bool
}

// StreamBuffer maintains a circular buffer of RTP packets for a stream
type StreamBuffer struct {
	mu       sync.RWMutex
	packets  []packet      // circular buffer of packets
	maxAge   time.Duration // how long to keep packets
	codecs   []*core.Codec
	running  bool
}

// NewStreamBuffer creates a new buffer with the specified max age
func NewStreamBuffer(maxAge time.Duration) *StreamBuffer {
	return &StreamBuffer{
		packets: make([]packet, 0, 1000), // pre-allocate for efficiency
		maxAge:  maxAge,
	}
}

// AddTrack is called when a track is discovered
func (b *StreamBuffer) AddTrack(codec *core.Codec) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.codecs = append(b.codecs, codec)
}

// AddPacket stores an RTP packet in the buffer
func (b *StreamBuffer) AddPacket(trackID byte, pkt *rtp.Packet, isKey bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	// Add to buffer
	b.packets = append(b.packets, packet{
		timestamp: time.Now(),
		packet:    pkt,
		trackID:   trackID,
		isKey:     isKey,
	})

	// Clean old packets
	cutoff := time.Now().Add(-b.maxAge)
	i := 0
	for i < len(b.packets) && b.packets[i].timestamp.Before(cutoff) {
		i++
	}
	if i > 0 {
		b.packets = b.packets[i:]
	}
}

// WaitForData waits until the buffer has data available or timeout is reached
func (b *StreamBuffer) WaitForData(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		b.mu.RLock()
		hasData := len(b.codecs) > 0 && len(b.packets) > 0
		b.mu.RUnlock()
		if hasData {
			return true
		}
		time.Sleep(100 * time.Millisecond)
	}
	return false
}

// GetLastNSeconds returns the init segment and fragments from the last N seconds
// Returns nil if no data is available
func (b *StreamBuffer) GetLastNSeconds(seconds int) (init []byte, fragments []byte, codecs []*core.Codec) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	if len(b.codecs) == 0 || len(b.packets) == 0 {
		return nil, nil, nil
	}

	cutoff := time.Now().Add(-time.Duration(seconds) * time.Second)

	// Find the first keyframe at or before the cutoff
	startIdx := -1
	for i := 0; i < len(b.packets); i++ {
		if b.packets[i].timestamp.Before(cutoff) {
			continue
		}
		// Found first packet in time window
		// Now find the last keyframe before this point
		for j := i; j >= 0; j-- {
			if b.packets[j].isKey {
				startIdx = j
				break
			}
		}
		if startIdx == -1 {
			// No keyframe found, start from first packet in window
			startIdx = i
		}
		break
	}

	if startIdx == -1 {
		// No packets in time window, return all packets from last keyframe
		for i := len(b.packets) - 1; i >= 0; i-- {
			if b.packets[i].isKey {
				startIdx = i
				break
			}
		}
		if startIdx == -1 {
			startIdx = 0
		}
	}

	// Create a fresh muxer for clean timestamps
	muxer := &pkgmp4.Muxer{}
	for _, codec := range b.codecs {
		muxer.AddTrack(codec)
	}
	muxer.Reset()

	// Generate init segment
	initBytes, err := muxer.GetInit()
	if err != nil {
		return nil, nil, nil
	}

	// Mux packets starting from startIdx
	var buf bytes.Buffer
	for i := startIdx; i < len(b.packets); i++ {
		p := b.packets[i]
		fragment := muxer.GetPayload(p.trackID, p.packet)
		buf.Write(fragment)
	}

	return initBytes, buf.Bytes(), b.codecs
}

// BufferConsumer is a consumer that writes RTP packets to a StreamBuffer
type BufferConsumer struct {
	core.Connection
	buffer *StreamBuffer
	mu     sync.Mutex
	start  bool
}

// NewBufferConsumer creates a consumer that writes to the given buffer
func NewBufferConsumer(buffer *StreamBuffer, medias []*core.Media) *BufferConsumer {
	return &BufferConsumer{
		Connection: core.Connection{
			ID:         core.NewID(),
			FormatName: "mp4",
			Medias:     medias,
		},
		buffer: buffer,
	}
}

func (c *BufferConsumer) AddTrack(media *core.Media, _ *core.Codec, track *core.Receiver) error {
	trackID := byte(len(c.Senders))
	codec := track.Codec.Clone()

	// Add track to buffer
	c.buffer.AddTrack(codec)

	handler := core.NewSender(media, codec)

	switch track.Codec.Name {
	case core.CodecH264:
		handler.Handler = func(packet *rtp.Packet) {
			isKey := h264.IsKeyframe(packet.Payload)
			if !c.start {
				if !isKey {
					return
				}
				c.start = true
			}

			c.mu.Lock()
			c.buffer.AddPacket(trackID, packet, isKey)
			c.mu.Unlock()
		}

		if track.Codec.IsRTP() {
			handler.Handler = h264.RTPDepay(track.Codec, handler.Handler)
		} else {
			handler.Handler = h264.RepairAVCC(track.Codec, handler.Handler)
		}

	case core.CodecH265:
		handler.Handler = func(packet *rtp.Packet) {
			isKey := h265.IsKeyframe(packet.Payload)
			if !c.start {
				if !isKey {
					return
				}
				c.start = true
			}

			c.mu.Lock()
			c.buffer.AddPacket(trackID, packet, isKey)
			c.mu.Unlock()
		}

		if track.Codec.IsRTP() {
			handler.Handler = h265.RTPDepay(track.Codec, handler.Handler)
		} else {
			handler.Handler = h265.RepairAVCC(track.Codec, handler.Handler)
		}

	default:
		// Audio and other tracks
		handler.Handler = func(packet *rtp.Packet) {
			if !c.start {
				return
			}

			c.mu.Lock()
			c.buffer.AddPacket(trackID, packet, false) // audio not marked as keyframe
			c.mu.Unlock()
		}

		switch track.Codec.Name {
		case core.CodecAAC:
			if track.Codec.IsRTP() {
				handler.Handler = aac.RTPDepay(handler.Handler)
			}
		case core.CodecOpus, core.CodecMP3: // no changes
		case core.CodecPCMA, core.CodecPCMU, core.CodecPCM, core.CodecPCML:
			codec.Name = core.CodecFLAC
			if codec.Channels == 2 {
				// hacky way for support two channels audio
				codec.Channels = 1
				codec.ClockRate *= 2
			}
			handler.Handler = pcm.FLACEncoder(track.Codec.Name, codec.ClockRate, handler.Handler)
		}
	}

	handler.HandleRTP(track)
	c.Senders = append(c.Senders, handler)

	return nil
}

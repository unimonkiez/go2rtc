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

// fragment represents a single MP4 fragment (moof+mdat) with metadata
type fragment struct {
	timestamp time.Time
	data      []byte
	isKey     bool // true if this fragment starts with a keyframe (for video)
}

// StreamBuffer maintains a circular buffer of MP4 fragments for a stream
type StreamBuffer struct {
	mu        sync.RWMutex
	init      []byte       // MP4 init segment (ftyp + moov)
	fragments []fragment   // circular buffer of fragments
	maxAge    time.Duration // how long to keep fragments
	codecs    []*core.Codec
	running   bool

	// muxer for creating MP4 fragments
	muxer *pkgmp4.Muxer
}

// NewStreamBuffer creates a new buffer with the specified max age
func NewStreamBuffer(maxAge time.Duration) *StreamBuffer {
	return &StreamBuffer{
		fragments: make([]fragment, 0, 1000), // pre-allocate for efficiency
		maxAge:    maxAge,
		muxer:     &pkgmp4.Muxer{},
	}
}

// AddTrack is called when a track is discovered
func (b *StreamBuffer) AddTrack(codec *core.Codec) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.muxer.AddTrack(codec)
	b.codecs = append(b.codecs, codec)
	// Init will be generated lazily when first fragment is added
}

// AddFragment stores a fragment in the buffer
func (b *StreamBuffer) AddFragment(trackID byte, packet *rtp.Packet, isKey bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	// Generate init segment lazily (after all tracks have been added)
	if b.init == nil && len(b.codecs) > 0 {
		init, err := b.muxer.GetInit()
		if err == nil {
			b.init = init
		}
	}
	if b.init == nil {
		return // init not ready yet
	}

	// Generate MP4 fragment
	data := b.muxer.GetPayload(trackID, packet)

	// Add to buffer
	b.fragments = append(b.fragments, fragment{
		timestamp: time.Now(),
		data:      data,
		isKey:     isKey,
	})

	// Clean old fragments
	cutoff := time.Now().Add(-b.maxAge)
	i := 0
	for i < len(b.fragments) && b.fragments[i].timestamp.Before(cutoff) {
		i++
	}
	if i > 0 {
		b.fragments = b.fragments[i:]
	}
}

// WaitForData waits until the buffer has data available or timeout is reached
func (b *StreamBuffer) WaitForData(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		b.mu.RLock()
		hasData := b.init != nil && len(b.fragments) > 0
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

	if b.init == nil || len(b.fragments) == 0 {
		return nil, nil, nil
	}

	cutoff := time.Now().Add(-time.Duration(seconds) * time.Second)

	// Find the first keyframe at or before the cutoff
	startIdx := -1
	for i := 0; i < len(b.fragments); i++ {
		if b.fragments[i].timestamp.Before(cutoff) {
			continue
		}
		// Found first fragment in time window
		// Now find the last keyframe before this point
		for j := i; j >= 0; j-- {
			if b.fragments[j].isKey {
				startIdx = j
				break
			}
		}
		if startIdx == -1 {
			// No keyframe found, start from first fragment in window
			startIdx = i
		}
		break
	}

	if startIdx == -1 {
		// No fragments in time window, return all fragments from last keyframe
		for i := len(b.fragments) - 1; i >= 0; i-- {
			if b.fragments[i].isKey {
				startIdx = i
				break
			}
		}
		if startIdx == -1 {
			startIdx = 0
		}
	}

	// Concatenate fragments
	var buf bytes.Buffer
	for i := startIdx; i < len(b.fragments); i++ {
		buf.Write(b.fragments[i].data)
	}

	return b.init, buf.Bytes(), b.codecs
}

// BufferConsumer is a consumer that writes MP4 fragments to a StreamBuffer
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

	// Add track to buffer's muxer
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
			c.buffer.AddFragment(trackID, packet, isKey)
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
			c.buffer.AddFragment(trackID, packet, isKey)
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
			c.buffer.AddFragment(trackID, packet, false) // audio not marked as keyframe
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

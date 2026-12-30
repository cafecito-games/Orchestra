package mcpbridge

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
)

const (
	StatusStateConnecting = "connecting"
	StatusStateOnline     = "online"
	StatusStateOffline    = "offline"
	// StatusStateRejected means the hub answered but refused this session.
	StatusStateRejected = "rejected, restart session"

	statusLineSeparator       = " · "
	statusLineMaxCount        = 99
	statusLineMaxHandleLength = 64
)

// SessionStatusSnapshot is what a harness status line shows. Counts are nil
// when they are unknown. An empty State means there is nothing to show.
type SessionStatusSnapshot struct {
	State        string
	Handle       string
	UnreadMail   *int
	LobbyMention *int
	LobbyUnread  *int
}

// Segments returns the separate fields of the status line, in display order.
func (snapshot SessionStatusSnapshot) Segments() []string {
	if snapshot.State == "" {
		return nil
	}
	handle := displayHandle(snapshot.Handle)
	if handle == "" {
		return []string{"♪ orchestra " + snapshot.State}
	}
	segments := []string{"♪ " + handle, snapshot.State}
	if snapshot.State != StatusStateOnline {
		return segments
	}
	for _, field := range []struct {
		label string
		count *int
	}{
		{label: "✉", count: snapshot.UnreadMail},
		{label: "@", count: snapshot.LobbyMention},
		{label: "lobby", count: snapshot.LobbyUnread},
	} {
		if field.count == nil || *field.count <= 0 {
			continue
		}
		value := strconv.Itoa(*field.count)
		if *field.count > statusLineMaxCount {
			value = fmt.Sprintf("%d+", statusLineMaxCount)
		}
		segments = append(segments, field.label+" "+value)
	}
	return segments
}

func (snapshot SessionStatusSnapshot) Text() string {
	return strings.Join(snapshot.Segments(), statusLineSeparator)
}

// displayHandle drops control and formatting characters, because the handle
// comes from the hub and is written to a terminal.
func displayHandle(raw string) string {
	printable := strings.Map(func(character rune) rune {
		if !unicode.IsPrint(character) {
			return -1
		}
		return character
	}, raw)
	characters := []rune(strings.TrimSpace(printable))
	if len(characters) > statusLineMaxHandleLength {
		characters = characters[:statusLineMaxHandleLength]
	}
	return string(characters)
}

package service

import (
	"context"

	identity "github.com/openabstractions/abstraction-identity"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

// privateReader decides, once per read, who sees private values: an
// attribute whose key ends ".private" reaches only the record's emitter and
// the person's own log viewer (LOG-P12; ruling O4 of 2026-11-22). Every other
// reader receives the record without it.
type privateReader struct {
	caller string
	peer   *identity.Peer
	r      *receiver
	person func() bool
	asked  bool
	admits bool
	// own caches, per emitter program, whether it is the caller's own.
	own map[string]bool
}

func (r *receiver) privateReader(ctx context.Context, peer *identity.Peer, caller string) *privateReader {
	return &privateReader{caller: caller, peer: peer, r: r, person: func() bool { return peer != nil && r.memoryPersonAdmits(ctx, peer) == nil }}
}

func (p *privateReader) ownEmitter(emitter string) bool {
	own, ok := p.own[emitter]
	if !ok {
		if p.own == nil {
			p.own = map[string]bool{}
		}
		own = p.r.ownRecords(p.peer, emitter, p.caller)
		p.own[emitter] = own
	}
	return own
}

// record returns the record as this reader may see it. emitter is the
// program the store attributed it to; "" when it has none.
func (p *privateReader) record(rec wire.Record, emitter string) wire.Record {
	private := false
	for k := range rec.Attrs {
		if logstore.PrivateAttr(k) {
			private = true
			break
		}
	}
	if !private || emitter != "" && p.ownEmitter(emitter) {
		return rec
	}
	if !p.asked {
		p.asked, p.admits = true, p.person()
	}
	if p.admits {
		return rec
	}
	attrs := make(map[string]string, len(rec.Attrs))
	for k, v := range rec.Attrs {
		if !logstore.PrivateAttr(k) {
			attrs[k] = v
		}
	}
	rec.Attrs = attrs
	return rec
}

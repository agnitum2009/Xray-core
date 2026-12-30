package dispatcher

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/features/routing"
	routing_session "github.com/xtls/xray-core/features/routing/session"
	"github.com/xtls/xray-core/features/stats"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
	"golang.org/x/time/rate"
)

var errSniffingTimeout = errors.New("timeout on sniffing")

var (
	deviceLimitUsers sync.Map // email -> *deviceQuota
	speedLimiters    sync.Map // email/direction -> *userSpeedLimiter
)

type deviceQuota struct {
	mu      sync.Mutex
	ips     map[string]uint32
	devices uint32
}

type sessionLimitWriter struct {
	buf.Writer
	release func()
}

func (w *sessionLimitWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	err := w.Writer.WriteMultiBuffer(mb)
	if err != nil {
		w.release()
	}
	return err
}

func (w *sessionLimitWriter) Close() error {
	w.release()
	return common.Close(w.Writer)
}

func wrapSessionLimitLink(link *transport.Link, release func()) {
	link.Writer = &sessionLimitWriter{Writer: link.Writer, release: release}
}

func watchSessionRelease(ctx context.Context, release func()) {
	if ctx == nil || release == nil {
		return
	}
	context.AfterFunc(ctx, release)
}

func admitSessionForLink(ctx context.Context, tracker *stats.SessionTracker, link *transport.Link) bool {
	if tracker == nil || ctx == nil {
		return true
	}
	inbound := session.InboundFromContext(ctx)
	if inbound == nil || inbound.User == nil || inbound.User.Email == "" {
		return true
	}
	release, ok := tracker.Begin(inbound.User.Email, inbound.User.SessionLimit)
	if !ok {
		return false
	}
	wrapSessionLimitLink(link, release)
	watchSessionRelease(ctx, release)
	return true
}

type userSpeedLimiter struct {
	mu      sync.Mutex
	limit   uint64
	limiter atomic.Pointer[rate.Limiter]
}

func allowDevice(ctx context.Context, email string, limit uint32, ip string) bool {
	if limit == 0 || email == "" || ip == "" {
		return true
	}

	for {
		var q *deviceQuota
		if raw, ok := deviceLimitUsers.Load(email); ok {
			q = raw.(*deviceQuota)
		} else {
			candidate := &deviceQuota{ips: make(map[string]uint32)}
			raw, _ := deviceLimitUsers.LoadOrStore(email, candidate)
			q = raw.(*deviceQuota)
		}

		q.mu.Lock()
		cur, ok := deviceLimitUsers.Load(email)
		if !ok || cur != q {
			q.mu.Unlock()
			continue
		}

		refs, exists := q.ips[ip]
		if exists {
			q.ips[ip] = refs + 1
		} else {
			if q.devices >= limit {
				q.mu.Unlock()
				return false
			}
			q.ips[ip] = 1
			q.devices++
		}
		q.mu.Unlock()

		context.AfterFunc(ctx, func() {
			q.mu.Lock()
			refs, ok := q.ips[ip]
			if ok {
				if refs <= 1 {
					delete(q.ips, ip)
					if q.devices > 0 {
						q.devices--
					}
				} else {
					q.ips[ip] = refs - 1
				}
			}
			if q.devices == 0 {
				deviceLimitUsers.CompareAndDelete(email, q)
			}
			q.mu.Unlock()
		})
		return true
	}
}

func closeLink(link *transport.Link) {
	if link == nil {
		return
	}
	common.Interrupt(link.Reader)
	common.Interrupt(link.Writer)
	_ = common.Close(link.Reader)
	_ = common.Close(link.Writer)
}

type speedLimitWriter struct {
	ctx    context.Context
	writer buf.Writer
	state  *userSpeedLimiter
}

func speedLimitKey(email, direction string) string {
	return strings.ToLower(email) + "\x00" + direction
}

func (s *userSpeedLimiter) setLimit(limit uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.limit == limit {
		return
	}
	s.limit = limit
	s.limiter.Store(newTokenLimiter(limit))
}

func (s *userSpeedLimiter) current() *rate.Limiter {
	return s.limiter.Load()
}

func newTokenLimiter(limit uint64) *rate.Limiter {
	if limit == 0 {
		return nil
	}

	maxInt := int(^uint(0) >> 1)
	burst := maxInt
	if limit <= uint64(maxInt) {
		burst = int(limit)
	}
	if burst < buf.Size {
		burst = buf.Size
	}
	return rate.NewLimiter(rate.Limit(limit), burst)
}

func lookupSpeedState(email, direction string, initial uint64) *userSpeedLimiter {
	key := speedLimitKey(email, direction)
	if value, ok := speedLimiters.Load(key); ok {
		return value.(*userSpeedLimiter)
	}

	state := &userSpeedLimiter{limit: initial}
	state.limiter.Store(newTokenLimiter(initial))
	value, _ := speedLimiters.LoadOrStore(key, state)
	return value.(*userSpeedLimiter)
}

// SyncUserSpeedLimits applies the authoritative upload and download speed limits for email.
func SyncUserSpeedLimits(email string, upLimit, downLimit uint64) {
	if email == "" {
		return
	}
	lookupSpeedState(email, "up", upLimit).setLimit(upLimit)
	lookupSpeedState(email, "down", downLimit).setLimit(downLimit)
}

func newSpeedLimitWriter(ctx context.Context, writer buf.Writer, email, direction string, bytesPerSecond uint64) buf.Writer {
	if email == "" {
		return writer
	}
	return &speedLimitWriter{
		ctx:    ctx,
		writer: writer,
		state:  lookupSpeedState(email, direction, bytesPerSecond),
	}
}

func waitSpeedLimit(ctx context.Context, limiter *rate.Limiter, bytes int) error {
	remaining := bytes
	burst := limiter.Burst()
	for remaining > 0 {
		n := remaining
		if n > burst {
			n = burst
		}
		if err := limiter.WaitN(ctx, n); err != nil {
			return err
		}
		remaining -= n
	}
	return nil
}

func (w *speedLimitWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	if limiter := w.state.current(); limiter != nil {
		if err := waitSpeedLimit(w.ctx, limiter, int(mb.Len())); err != nil {
			return err
		}
	}
	return w.writer.WriteMultiBuffer(mb)
}

func (w *speedLimitWriter) Close() error {
	return common.Close(w.writer)
}

func (w *speedLimitWriter) Interrupt() {
	common.Interrupt(w.writer)
}

type speedLimitReader struct {
	ctx    context.Context
	reader buf.Reader
	state  *userSpeedLimiter
}

func newSpeedLimitReader(ctx context.Context, reader buf.Reader, email, direction string, bytesPerSecond uint64) buf.Reader {
	if email == "" {
		return reader
	}
	return &speedLimitReader{
		ctx:    ctx,
		reader: reader,
		state:  lookupSpeedState(email, direction, bytesPerSecond),
	}
}

func (r *speedLimitReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	return r.applyLimit(r.reader.ReadMultiBuffer())
}

// ReadMultiBufferTimeout satisfies buf.TimeoutReader so callers such as the
// sniffing cachedReader can type-assert wrapped readers safely without panicking.
// Timeout semantics and background read caching stay owned by the inner reader.
func (r *speedLimitReader) ReadMultiBufferTimeout(timeout time.Duration) (buf.MultiBuffer, error) {
	if tr, ok := r.reader.(buf.TimeoutReader); ok {
		return r.applyLimit(tr.ReadMultiBufferTimeout(timeout))
	}
	return r.ReadMultiBuffer()
}

func (r *speedLimitReader) applyLimit(mb buf.MultiBuffer, err error) (buf.MultiBuffer, error) {
	if err != nil || mb.IsEmpty() {
		return mb, err
	}
	if limiter := r.state.current(); limiter != nil {
		if waitErr := waitSpeedLimit(r.ctx, limiter, int(mb.Len())); waitErr != nil {
			mb = buf.ReleaseMulti(mb)
			return nil, waitErr
		}
	}
	return mb, nil
}

func (r *speedLimitReader) Close() error {
	return common.Close(r.reader)
}

func (r *speedLimitReader) Interrupt() {
	common.Interrupt(r.reader)
}

type cachedReader struct {
	sync.Mutex
	reader buf.TimeoutReader // *pipe.Reader or *buf.TimeoutWrapperReader
	cache  buf.MultiBuffer
}

func (r *cachedReader) Cache(b *buf.Buffer, deadline time.Duration) error {
	mb, err := r.reader.ReadMultiBufferTimeout(deadline)
	if err != nil {
		return err
	}
	r.Lock()
	if !mb.IsEmpty() {
		r.cache, _ = buf.MergeMulti(r.cache, mb)
	}
	b.Clear()
	rawBytes := b.Extend(min(r.cache.Len(), b.Cap()))
	n := r.cache.Copy(rawBytes)
	b.Resize(0, int32(n))
	r.Unlock()
	return nil
}

func (r *cachedReader) readInternal() buf.MultiBuffer {
	r.Lock()
	defer r.Unlock()

	if r.cache != nil && !r.cache.IsEmpty() {
		mb := r.cache
		r.cache = nil
		return mb
	}

	return nil
}

func (r *cachedReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	mb := r.readInternal()
	if mb != nil {
		return mb, nil
	}

	return r.reader.ReadMultiBuffer()
}

func (r *cachedReader) ReadMultiBufferTimeout(timeout time.Duration) (buf.MultiBuffer, error) {
	mb := r.readInternal()
	if mb != nil {
		return mb, nil
	}

	return r.reader.ReadMultiBufferTimeout(timeout)
}

func (r *cachedReader) Interrupt() {
	r.Lock()
	if r.cache != nil {
		r.cache = buf.ReleaseMulti(r.cache)
	}
	r.Unlock()
	if p, ok := r.reader.(*pipe.Reader); ok {
		p.Interrupt()
	}
}

// DefaultDispatcher is a default implementation of Dispatcher.
type DefaultDispatcher struct {
	ohm      outbound.Manager
	router   routing.Router
	policy   policy.Manager
	stats    stats.Manager
	sessions *stats.SessionTracker
	fdns     dns.FakeDNSEngine
}

func init() {
	common.Must(common.RegisterConfig((*Config)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		d := new(DefaultDispatcher)
		if err := core.RequireFeatures(ctx, func(om outbound.Manager, router routing.Router, pm policy.Manager, sm stats.Manager, dc dns.Client) error {
			core.OptionalFeatures(ctx, func(fdns dns.FakeDNSEngine) {
				d.fdns = fdns
			})
			return d.Init(config.(*Config), om, router, pm, sm)
		}); err != nil {
			return nil, err
		}
		return d, nil
	}))
}

// Init initializes DefaultDispatcher.
func (d *DefaultDispatcher) Init(config *Config, om outbound.Manager, router routing.Router, pm policy.Manager, sm stats.Manager) error {
	d.ohm = om
	d.router = router
	d.policy = pm
	d.stats = sm
	if provider, ok := sm.(stats.SessionProvider); ok {
		d.sessions = provider.Sessions()
	} else {
		d.sessions = new(stats.SessionTracker)
	}
	return nil
}

// Type implements common.HasType.
func (*DefaultDispatcher) Type() interface{} {
	return routing.DispatcherType()
}

// Start implements common.Runnable.
func (*DefaultDispatcher) Start() error {
	return nil
}

// Close implements common.Closable.
func (*DefaultDispatcher) Close() error { return nil }

func (d *DefaultDispatcher) getLink(ctx context.Context) (*transport.Link, *transport.Link, bool) {
	opt := pipe.OptionsFromContext(ctx)
	uplinkReader, uplinkWriter := pipe.New(opt...)
	downlinkReader, downlinkWriter := pipe.New(opt...)

	inboundLink := &transport.Link{
		Reader: downlinkReader,
		Writer: uplinkWriter,
	}

	outboundLink := &transport.Link{
		Reader: uplinkReader,
		Writer: downlinkWriter,
	}

	sessionInbound := session.InboundFromContext(ctx)
	var user *protocol.MemoryUser
	if sessionInbound != nil {
		user = sessionInbound.User
	}

	if user != nil && len(user.Email) > 0 {
		if sessionInbound != nil && !allowDevice(ctx, user.Email, user.DeviceLimit, sessionInbound.Source.Address.String()) {
			closeLink(inboundLink)
			closeLink(outboundLink)
			return inboundLink, outboundLink, true
		}
		releaseSession, ok := d.sessions.Begin(user.Email, user.SessionLimit)
		if !ok {
			closeLink(inboundLink)
			closeLink(outboundLink)
			return inboundLink, outboundLink, true
		}
		wrapSessionLimitLink(inboundLink, releaseSession)
		wrapSessionLimitLink(outboundLink, releaseSession)
		watchSessionRelease(ctx, releaseSession)

		p := d.policy.ForLevel(user.Level)
		if p.Stats.UserUplink {
			name := "user>>>" + user.Email + ">>>traffic>>>uplink"
			if c, _ := d.stats.GetOrRegisterCounter(name); c != nil {
				inboundLink.Writer = &SizeStatWriter{
					Counter: c,
					Writer:  inboundLink.Writer,
				}
			}
		}
		if p.Stats.UserDownlink {
			name := "user>>>" + user.Email + ">>>traffic>>>downlink"
			if c, _ := d.stats.GetOrRegisterCounter(name); c != nil {
				outboundLink.Writer = &SizeStatWriter{
					Counter: c,
					Writer:  outboundLink.Writer,
				}
			}
		}

		if p.Stats.UserOnline {
			trackOnlineIP(ctx, d.stats, user.Email, sessionInbound.Source.Address.String())
		}
		upLimit := user.UpSpeedLimit
		downLimit := user.DownSpeedLimit
		if downLimit == 0 {
			downLimit = user.SpeedLimit
		}
		inboundLink.Writer = newSpeedLimitWriter(ctx, inboundLink.Writer, user.Email, "up", upLimit)
		outboundLink.Writer = newSpeedLimitWriter(ctx, outboundLink.Writer, user.Email, "down", downLimit)
	}

	return inboundLink, outboundLink, false
}

func wrapLink(ctx context.Context, policyManager policy.Manager, statsManager stats.Manager, link *transport.Link) (*transport.Link, bool) {
	sessionInbound := session.InboundFromContext(ctx)
	var user *protocol.MemoryUser
	if sessionInbound != nil {
		user = sessionInbound.User
	}

	link.Reader = &buf.TimeoutWrapperReader{Reader: link.Reader}

	if user != nil && len(user.Email) > 0 {
		if sessionInbound != nil && !allowDevice(ctx, user.Email, user.DeviceLimit, sessionInbound.Source.Address.String()) {
			closeLink(link)
			return link, false
		}
		p := policyManager.ForLevel(user.Level)
		if p.Stats.UserUplink {
			name := "user>>>" + user.Email + ">>>traffic>>>uplink"
			if c, _ := statsManager.GetOrRegisterCounter(name); c != nil {
				link.Reader.(*buf.TimeoutWrapperReader).Counter = c
			}
		}
		if p.Stats.UserDownlink {
			name := "user>>>" + user.Email + ">>>traffic>>>downlink"
			if c, _ := statsManager.GetOrRegisterCounter(name); c != nil {
				link.Writer = &SizeStatWriter{
					Counter: c,
					Writer:  link.Writer,
				}
			}
		}
		if p.Stats.UserOnline {
			trackOnlineIP(ctx, statsManager, user.Email, sessionInbound.Source.Address.String())
		}
		upLimit := user.UpSpeedLimit
		downLimit := user.DownSpeedLimit
		if downLimit == 0 {
			downLimit = user.SpeedLimit
		}
		link.Reader = newSpeedLimitReader(ctx, link.Reader, user.Email, "up", upLimit)
		link.Writer = newSpeedLimitWriter(ctx, link.Writer, user.Email, "down", downLimit)
	}

	return link, true
}

func WrapLinkChecked(ctx context.Context, policyManager policy.Manager, statsManager stats.Manager, link *transport.Link) (*transport.Link, bool) {
	out, ok := wrapLink(ctx, policyManager, statsManager, link)
	if !ok {
		return out, false
	}
	var tracker *stats.SessionTracker
	if statsManager != nil {
		if p, ok := statsManager.(stats.SessionProvider); ok {
			tracker = p.Sessions()
		}
	}
	if tracker != nil && !admitSessionForLink(ctx, tracker, out) {
		closeLink(out)
		return out, false
	}
	return out, true
}

func WrapLink(ctx context.Context, policyManager policy.Manager, statsManager stats.Manager, link *transport.Link) *transport.Link {
	link, _ = WrapLinkChecked(ctx, policyManager, statsManager, link)
	return link
}

func trackOnlineIP(ctx context.Context, sm stats.Manager, email, ip string) {
	name := "user>>>" + email + ">>>online"
	if om, _ := sm.GetOrRegisterOnlineMap(name); om != nil {
		om.AddIP(ip)
		context.AfterFunc(ctx, func() { om.RemoveIP(ip) })
	}
}

func (d *DefaultDispatcher) shouldOverride(ctx context.Context, result SniffResult, request session.SniffingRequest, destination net.Destination) bool {
	domain := result.Domain()
	if domain == "" {
		return false
	}
	if request.ExcludeForDomain != nil && request.ExcludeForDomain.MatchAny(strings.ToLower(domain)) {
		return false
	}
	if request.ExcludeForIP != nil && destination.Address.Family().IsIP() && request.ExcludeForIP.Match(destination.Address.IP()) {
		return false
	}
	protocolString := result.Protocol()
	if resComp, ok := result.(SnifferResultComposite); ok {
		protocolString = resComp.ProtocolForDomainResult()
	}
	for _, p := range request.OverrideDestinationForProtocol {
		if strings.HasPrefix(protocolString, p) || strings.HasPrefix(p, protocolString) {
			return true
		}
		if fkr0, ok := d.fdns.(dns.FakeDNSEngineRev0); ok && protocolString != "bittorrent" && p == "fakedns" &&
			fkr0.IsIPInIPPool(destination.Address) {
			errors.LogInfo(ctx, "Using sniffer ", protocolString, " since the fake DNS missed")
			return true
		}
		if resultSubset, ok := result.(SnifferIsProtoSubsetOf); ok {
			if resultSubset.IsProtoSubsetOf(p) {
				return true
			}
		}
	}

	return false
}

// Dispatch implements routing.Dispatcher.
func (d *DefaultDispatcher) Dispatch(ctx context.Context, destination net.Destination) (*transport.Link, error) {
	if !destination.IsValid() {
		panic("Dispatcher: Invalid destination.")
	}
	outbounds := session.OutboundsFromContext(ctx)
	if len(outbounds) == 0 {
		outbounds = []*session.Outbound{{}}
		ctx = session.ContextWithOutbounds(ctx, outbounds)
	}
	ob := outbounds[len(outbounds)-1]
	ob.OriginalTarget = destination
	ob.Target = destination
	content := session.ContentFromContext(ctx)
	if content == nil {
		content = new(session.Content)
		ctx = session.ContextWithContent(ctx, content)
	}

	sniffingRequest := content.SniffingRequest
	inbound, outbound, rejected := d.getLink(ctx)
	if rejected {
		return inbound, errors.New("device or session limit exceeded").AtInfo()
	}
	if !sniffingRequest.Enabled {
		go d.routedDispatch(ctx, outbound, destination)
	} else {
		go func() {
			cReader := &cachedReader{
				reader: outbound.Reader.(*pipe.Reader),
			}
			outbound.Reader = cReader
			result, err := sniffer(ctx, cReader, sniffingRequest.MetadataOnly, destination.Network)
			if err == nil {
				content.Protocol = result.Protocol()
			}
			if err == nil && d.shouldOverride(ctx, result, sniffingRequest, destination) {
				domain := result.Domain()
				errors.LogInfo(ctx, "sniffed domain: ", domain)
				destination.Address = net.ParseAddress(domain)
				protocol := result.Protocol()
				if resComp, ok := result.(SnifferResultComposite); ok {
					protocol = resComp.ProtocolForDomainResult()
				}
				isFakeIP := false
				if fkr0, ok := d.fdns.(dns.FakeDNSEngineRev0); ok && fkr0.IsIPInIPPool(ob.Target.Address) {
					isFakeIP = true
				}
				if sniffingRequest.RouteOnly && protocol != "fakedns" && protocol != "fakedns+others" && !isFakeIP {
					ob.RouteTarget = destination
				} else {
					ob.Target = destination
				}
			}
			d.routedDispatch(ctx, outbound, destination)
		}()
	}
	return inbound, nil
}

// DispatchLink implements routing.Dispatcher.
func (d *DefaultDispatcher) DispatchLink(ctx context.Context, destination net.Destination, outbound *transport.Link) error {
	if !destination.IsValid() {
		return errors.New("Dispatcher: Invalid destination.")
	}
	outbounds := session.OutboundsFromContext(ctx)
	if len(outbounds) == 0 {
		outbounds = []*session.Outbound{{}}
		ctx = session.ContextWithOutbounds(ctx, outbounds)
	}
	ob := outbounds[len(outbounds)-1]
	ob.OriginalTarget = destination
	ob.Target = destination
	content := session.ContentFromContext(ctx)
	if content == nil {
		content = new(session.Content)
		ctx = session.ContextWithContent(ctx, content)
	}
	outbound, allowed := wrapLink(ctx, d.policy, d.stats, outbound)
	if !allowed {
		return errors.New("device limit exceeded").AtInfo()
	}
	if !admitSessionForLink(ctx, d.sessions, outbound) {
		closeLink(outbound)
		return errors.New("session limit exceeded")
	}
	sniffingRequest := content.SniffingRequest
	if !sniffingRequest.Enabled {
		d.routedDispatch(ctx, outbound, destination)
	} else {
		cReader := &cachedReader{
			reader: outbound.Reader.(buf.TimeoutReader),
		}
		outbound.Reader = cReader
		result, err := sniffer(ctx, cReader, sniffingRequest.MetadataOnly, destination.Network)
		if err == nil {
			content.Protocol = result.Protocol()
		}
		if err == nil && d.shouldOverride(ctx, result, sniffingRequest, destination) {
			domain := result.Domain()
			errors.LogInfo(ctx, "sniffed domain: ", domain)
			destination.Address = net.ParseAddress(domain)
			protocol := result.Protocol()
			if resComp, ok := result.(SnifferResultComposite); ok {
				protocol = resComp.ProtocolForDomainResult()
			}
			isFakeIP := false
			if fkr0, ok := d.fdns.(dns.FakeDNSEngineRev0); ok && fkr0.IsIPInIPPool(ob.Target.Address) {
				isFakeIP = true
			}
			if sniffingRequest.RouteOnly && protocol != "fakedns" && protocol != "fakedns+others" && !isFakeIP {
				ob.RouteTarget = destination
			} else {
				ob.Target = destination
			}
		}
		d.routedDispatch(ctx, outbound, destination)
	}

	return nil
}

func sniffer(ctx context.Context, cReader *cachedReader, metadataOnly bool, network net.Network) (SniffResult, error) {
	payload := buf.NewWithSize(32767)
	defer payload.Release()

	sniffer := NewSniffer(ctx)

	metaresult, metadataErr := sniffer.SniffMetadata(ctx)

	if metadataOnly {
		return metaresult, metadataErr
	}

	contentResult, contentErr := func() (SniffResult, error) {
		cacheDeadline := 200 * time.Millisecond
		totalAttempt := 0
		for {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			default:
				cachingStartingTimeStamp := time.Now()
				err := cReader.Cache(payload, cacheDeadline)
				if err != nil {
					return nil, err
				}
				cachingTimeElapsed := time.Since(cachingStartingTimeStamp)
				cacheDeadline -= cachingTimeElapsed

				if !payload.IsEmpty() {
					result, err := sniffer.Sniff(ctx, payload.Bytes(), network)
					switch err {
					case common.ErrNoClue: // No Clue: protocol not matches, and sniffer cannot determine whether there will be a match or not
						totalAttempt++
					case protocol.ErrProtoNeedMoreData: // Protocol Need More Data: protocol matches, but need more data to complete sniffing
						// in this case, do not add totalAttempt(allow to read until timeout)
					default:
						return result, err
					}
				} else {
					totalAttempt++
				}
				if totalAttempt >= 2 || cacheDeadline <= 0 {
					return nil, errSniffingTimeout
				}
			}
		}
	}()
	if contentErr != nil && metadataErr == nil {
		return metaresult, nil
	}
	if contentErr == nil && metadataErr == nil {
		return CompositeResult(metaresult, contentResult), nil
	}
	return contentResult, contentErr
}

func (d *DefaultDispatcher) routedDispatch(ctx context.Context, link *transport.Link, destination net.Destination) {
	outbounds := session.OutboundsFromContext(ctx)
	ob := outbounds[len(outbounds)-1]

	var handler outbound.Handler

	routingLink := routing_session.AsRoutingContext(ctx)
	inTag := routingLink.GetInboundTag()
	isPickRoute := 0
	if forcedOutboundTag := session.GetForcedOutboundTagFromContext(ctx); forcedOutboundTag != "" {
		ctx = session.SetForcedOutboundTagToContext(ctx, "")
		if h := d.ohm.GetHandler(forcedOutboundTag); h != nil {
			isPickRoute = 1
			errors.LogInfo(ctx, "taking platform initialized detour [", forcedOutboundTag, "] for [", destination, "]")
			handler = h
		} else {
			errors.LogError(ctx, "non existing tag for platform initialized detour: ", forcedOutboundTag)
			common.Close(link.Writer)
			common.Interrupt(link.Reader)
			return
		}
	} else if d.router != nil {
		if route, err := d.router.PickRoute(routingLink); err == nil {
			outTag := route.GetOutboundTag()
			if h := d.ohm.GetHandler(outTag); h != nil {
				isPickRoute = 2
				if route.GetRuleTag() == "" {
					errors.LogInfo(ctx, "taking detour [", outTag, "] for [", destination, "]")
				} else {
					errors.LogInfo(ctx, "Hit route rule: [", route.GetRuleTag(), "] so taking detour [", outTag, "] for [", destination, "]")
				}
				handler = h
			} else {
				errors.LogWarning(ctx, "non existing outTag: ", outTag)
				common.Close(link.Writer)
				common.Interrupt(link.Reader)
				return // DO NOT CHANGE: the traffic shouldn't be processed by default outbound if the specified outbound tag doesn't exist (yet), e.g., VLESS Reverse Proxy
			}
		} else {
			errors.LogInfo(ctx, "default route for ", destination)
		}
	}

	if handler == nil {
		handler = d.ohm.GetDefaultHandler()
	}

	if handler == nil {
		errors.LogInfo(ctx, "default outbound handler not exist")
		common.Close(link.Writer)
		common.Interrupt(link.Reader)
		return
	}

	ob.Tag = handler.Tag()
	if accessMessage := log.AccessMessageFromContext(ctx); accessMessage != nil {
		if tag := handler.Tag(); tag != "" {
			if inTag == "" {
				accessMessage.Detour = tag
			} else if isPickRoute == 1 {
				accessMessage.Detour = inTag + " ==> " + tag
			} else if isPickRoute == 2 {
				accessMessage.Detour = inTag + " -> " + tag
			} else {
				accessMessage.Detour = inTag + " >> " + tag
			}
		}
		log.Record(accessMessage)
	}

	handler.Dispatch(ctx, link)
}

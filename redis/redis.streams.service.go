package redis

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/gota/workers"
	"github.com/0x626f/react"
	"github.com/0x626f/react/observability"
	goredis "github.com/redis/go-redis/v9"
)

const (
	streamsKeyField     = "key"
	streamsPayloadField = "payload"
)

var streamsAckScript = goredis.NewScript(`
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 then return 0 end
local delivery = pending[1]
if delivery[2] ~= ARGV[3] or tonumber(delivery[4]) ~= tonumber(ARGV[4]) then
  return -1
end
return redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
`)

var streamsDeadLetterScript = goredis.NewScript(`
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 then return 0 end
local delivery = pending[1]
if delivery[2] ~= ARGV[3] or tonumber(delivery[4]) ~= tonumber(ARGV[4]) then
  return -1
end
redis.call('XADD', KEYS[2], '*',
  'key', ARGV[5],
  'payload', ARGV[6],
  'source_stream', KEYS[1],
  'source_group', ARGV[1],
  'source_id', ARGV[2],
  'deliveries', ARGV[4])
redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
return 1
`)

// streamsRefreshScript resets the idle time of the entries ARGV[3..] that
// consumer ARGV[2] of group ARGV[1] still owns, keeping their delivery count,
// and returns their ids. An entry another consumer took is left alone.
var streamsRefreshScript = goredis.NewScript(`
local owned = {}
for index = 3, #ARGV do
  local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[index], ARGV[index], 1)
  if #pending == 1 and pending[1][2] == ARGV[2] then
    redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, ARGV[index], 'RETRYCOUNT', pending[1][4], 'JUSTID')
    owned[#owned + 1] = ARGV[index]
  end
end
return owned
`)

// streamsLeaveScript deletes consumer ARGV[2] from group ARGV[1] when it owns
// no pending entry, and returns 1 when it did. A consumer that still owns
// entries stays, so they remain claimable.
var streamsLeaveScript = goredis.NewScript(`
if #redis.call('XPENDING', KEYS[1], ARGV[1], '-', '+', 1, ARGV[2]) > 0 then return 0 end
redis.call('XGROUP', 'DELCONSUMER', KEYS[1], ARGV[1], ARGV[2])
return 1
`)

type streamsWorkerAssignment struct {
	subscription *streamsSubscription
	consumer     string
}

type streamsSubscription struct {
	ctx        context.Context
	cancel     context.CancelFunc
	stopCaller func() bool
	stream     string
	group      string
	config     StreamsConsumerConfig
	messages   chan StreamsMessage
	workers    int
	remaining  atomic.Int32

	// scheduleMu guards nextReclaim and nextTrim, which the subscription's
	// readers share.
	scheduleMu  sync.Mutex
	nextReclaim time.Time
	nextTrim    time.Time
}

// begin reports whether the task scheduled at next is due at now, and if so
// schedules it again after interval, so one reader of the subscription runs it.
func (subscription *streamsSubscription) begin(next *time.Time, now time.Time, interval time.Duration) bool {
	subscription.scheduleMu.Lock()
	defer subscription.scheduleMu.Unlock()
	if now.Before(*next) {
		return false
	}
	*next = now.Add(interval)
	return true
}

// StreamsService owns one fixed workers.Pool. Each Consume call reserves
// one or more pool workers as long-lived XREADGROUP readers and receives an
// unbuffered channel: a reader holds the entries it fetched, keeping them
// fresh in the pending list, until the receiver takes each one. It never
// creates a worker pool per stream.
type StreamsService struct {
	Lifecycle react.ILifecycle
	Logger    react.ILogger

	backend *Service
	config  StreamsConfig
	ctx     context.Context
	cancel  context.CancelFunc
	pool    *workers.Pool[streamsWorkerAssignment]
	id      string
	// cluster is true over a Redis Cluster, where Consume requires a stream
	// hash tag.
	cluster bool

	mu               sync.Mutex
	reservedWorkers  int
	nextSubscription uint64
	subscriptions    map[*streamsSubscription]struct{}
	stopping         bool
	shutdownOnce     sync.Once
}

var _ IStreamsService = (*StreamsService)(nil)

// NewStreamsService resolves every dependency from the feature factory,
// validates the application-provided configuration, and starts the one fixed
// inbound worker pool.
func NewStreamsService(injections gioc.Injections) (*StreamsService, error) {
	injections.Require(StreamsServiceInjections...)
	baseService := ResolveService(injections)
	configured := gioc.MustResolve[*StreamsConfig](StreamsConfigToken, injections)
	lifecycle := gioc.MustResolve[react.ILifecycle](react.ApplicationLifecycleToken, injections)
	logger := observability.ResolveLogger(injections)
	if baseService == nil || baseService.client == nil {
		// Without Redis there are no streams.
		return nil, nil
	}
	if configured == nil {
		return nil, errors.New("redis: streams config is required")
	}
	if lifecycle == nil {
		return nil, errors.New("redis: streams application lifecycle is required")
	}
	if logger == nil {
		return nil, errors.New("redis: streams logger is required")
	}
	config, err := configured.normalized()
	if err != nil {
		return nil, err
	}
	instanceID, err := newStreamsInstanceID()
	if err != nil {
		return nil, fmt.Errorf("redis: create streams consumer identity: %w", err)
	}
	ctx, cancel := lifecycle.DeriveContext()
	_, cluster := baseService.client.(*goredis.ClusterClient)
	service := &StreamsService{
		Lifecycle: lifecycle, Logger: logger, backend: baseService,
		config: config, ctx: ctx, cancel: cancel, id: instanceID, cluster: cluster,
		subscriptions: make(map[*streamsSubscription]struct{}),
	}
	// Assignment contexts carry application cancellation. Keeping the pool
	// context independent lets shutdown close and drain every queued assignment,
	// so each subscription gets exactly one final channel close.
	service.pool = workers.NewPool(context.Background(), workers.PoolParams[streamsWorkerAssignment]{
		Callback:  service.consumeAssignment,
		Workers:   config.WorkerCount,
		QueueSize: config.WorkerCount,
	})
	service.pool.OnError(func(poolErr error) {
		service.Logger.Error("redis streams worker failed: %v", poolErr)
	})
	service.pool.OnRecovery(func(recovered any) {
		service.Logger.Error("redis streams worker recovered panic: %v", recovered)
	})
	service.pool.Run()
	// The streams close with the resources, after the pre-shutdown hooks have
	// stopped the services that consume them, so no consumer sees its channel
	// close while it still runs. The service resolved the Redis client first,
	// so its hook runs before the client closes.
	lifecycle.AddHook(service.shutdown)
	return service, nil
}

// Publish JSON-encodes value and appends it to stream. A successful return
// means Redis accepted XADD; Redis persistence and replication remain server
// policy. Publish caps the stream only when MaximumStreamLength is set; see
// TrimInterval for retention that keeps unacknowledged entries.
func (service *StreamsService) Publish(ctx context.Context, stream string, key string, value any) error {
	if service == nil {
		return ErrStreamsClosed
	}
	service.mu.Lock()
	stopping := service.stopping || service.ctx.Err() != nil
	service.mu.Unlock()
	if stopping {
		return ErrStreamsClosed
	}
	if err := validateStreamsText("stream", stream, 1024); err != nil {
		return err
	}
	if err := validateStreamsText("key", key, 1024); err != nil {
		return err
	}
	if ctx == nil {
		return errors.New("redis: streams publish context is required")
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("redis: encode stream payload: %w", err)
	}
	if len(payload) > service.config.MaximumMessageBytes {
		return fmt.Errorf("redis: stream payload exceeds %d bytes", service.config.MaximumMessageBytes)
	}
	args := &goredis.XAddArgs{
		Stream: stream,
		Values: map[string]any{
			streamsKeyField:     key,
			streamsPayloadField: payload,
		},
	}
	if service.config.MaximumStreamLength > 0 {
		args.MaxLen = service.config.MaximumStreamLength
		args.Approx = true
	}
	if err = service.backend.client.XAdd(ctx, args).Err(); err != nil {
		return fmt.Errorf("redis: publish stream %q: %w", stream, err)
	}
	return nil
}

// Consume creates the group when needed, reserves readers from the one service
// pool, and returns an unbuffered manual-acknowledgement channel. At most one
// optional config is accepted. Cancelling ctx releases the reserved workers
// and closes the returned channel; each reader then leaves the group when it
// owns no pending entry. In cluster mode the stream name needs a hash tag
// ({…}), so that it shares a slot with its dead-letter stream; otherwise
// Consume fails with ErrStreamsHashTag.
func (service *StreamsService) Consume(
	ctx context.Context,
	group string,
	stream string,
	configs ...StreamsConsumerConfig,
) (<-chan StreamsMessage, error) {
	if service == nil {
		return nil, ErrStreamsClosed
	}
	if ctx == nil {
		return nil, errors.New("redis: streams consume context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateStreamsText("group", group, 256); err != nil {
		return nil, err
	}
	if err := validateStreamsText("stream", stream, 1024); err != nil {
		return nil, err
	}
	if service.cluster && !hasHashTag(stream) {
		return nil, fmt.Errorf("%w: %q; name it like {orders} or orders:{eu}", ErrStreamsHashTag, stream)
	}
	if len(configs) > 1 {
		return nil, errors.New("redis: streams Consume accepts at most one consumer config")
	}
	consumerConfig := StreamsConsumerConfig{}
	if len(configs) == 1 {
		consumerConfig = configs[0]
	}
	consumerConfig, err := consumerConfig.normalized(service.config)
	if err != nil {
		return nil, err
	}
	if err = service.reserveWorkers(consumerConfig.ConsumerCount); err != nil {
		return nil, err
	}
	if err = service.backend.client.XGroupCreateMkStream(ctx, stream, group, string(consumerConfig.StartFrom)).Err(); err != nil && !isGroupExists(err) {
		service.releaseWorkerReservation(consumerConfig.ConsumerCount)
		return nil, fmt.Errorf("redis: create stream group %q on %q: %w", group, stream, err)
	}
	if err = ctx.Err(); err != nil {
		service.releaseWorkerReservation(consumerConfig.ConsumerCount)
		return nil, err
	}

	subscriptionCtx, cancel := context.WithCancel(service.ctx)
	stopCaller := context.AfterFunc(ctx, cancel)
	now := time.Now()
	subscription := &streamsSubscription{
		ctx: subscriptionCtx, cancel: cancel, stopCaller: stopCaller,
		stream: stream, group: group, config: consumerConfig,
		messages:    make(chan StreamsMessage),
		workers:     consumerConfig.ConsumerCount,
		nextReclaim: now.Add(service.config.ReclaimInterval),
		nextTrim:    now.Add(service.config.TrimInterval),
	}
	subscription.remaining.Store(int32(consumerConfig.ConsumerCount))

	service.mu.Lock()
	if service.stopping || service.ctx.Err() != nil {
		service.reservedWorkers -= consumerConfig.ConsumerCount
		service.mu.Unlock()
		stopCaller()
		cancel()
		return nil, ErrStreamsClosed
	}
	service.nextSubscription++
	subscriptionNumber := service.nextSubscription
	service.subscriptions[subscription] = struct{}{}
	for workerIndex := range consumerConfig.ConsumerCount {
		service.pool.Queue() <- streamsWorkerAssignment{
			subscription: subscription,
			consumer:     fmt.Sprintf("react-%s-%d-%d", service.id, subscriptionNumber, workerIndex+1),
		}
	}
	service.mu.Unlock()
	return subscription.messages, nil
}

func (service *StreamsService) reserveWorkers(count int) error {
	service.mu.Lock()
	defer service.mu.Unlock()
	if service.stopping || service.ctx.Err() != nil {
		return ErrStreamsClosed
	}
	available := service.config.WorkerCount - service.reservedWorkers
	if count > available {
		return fmt.Errorf("%w: requested %d, available %d", ErrStreamsWorkerCapacity, count, available)
	}
	service.reservedWorkers += count
	return nil
}

func (service *StreamsService) releaseWorkerReservation(count int) {
	service.mu.Lock()
	service.reservedWorkers -= count
	service.mu.Unlock()
}

// Ack removes a delivery from the group's pending list. Ownership and delivery
// count are checked atomically so an old delivery cannot acknowledge a message
// that another consumer has already reclaimed. Ack is idempotent after success.
func (service *StreamsService) Ack(ctx context.Context, message StreamsMessage) error {
	if service == nil {
		return ErrStreamsClosed
	}
	if ctx == nil {
		return errors.New("redis: streams ack context is required")
	}
	receipt := message.receipt
	if receipt.service != service || receipt.consumer == "" || receipt.attempts < 1 {
		return errors.New("redis: stream message does not belong to this service")
	}
	if message.Stream != receipt.stream || message.Group != receipt.group || message.ID != receipt.id || message.Attempts != receipt.attempts {
		return errors.New("redis: stream message delivery metadata was modified")
	}
	result, err := streamsAckScript.Run(
		ctx,
		service.backend.client,
		[]string{receipt.stream},
		receipt.group,
		receipt.id,
		receipt.consumer,
		receipt.attempts,
	).Int64()
	if err != nil {
		return fmt.Errorf("redis: ack stream message %q: %w", message.ID, err)
	}
	if result < 0 {
		return fmt.Errorf("%w: message %q", ErrStreamsDeliveryLost, message.ID)
	}
	return nil
}

func (service *StreamsService) consumeAssignment(assignment streamsWorkerAssignment) error {
	subscription := assignment.subscription
	defer service.finishAssignment(subscription)
	defer service.leaveGroup(subscription, assignment.consumer)
	retryDelay := service.config.RetryMinimumDelay
	for {
		if err := subscription.ctx.Err(); err != nil {
			return nil
		}
		now := time.Now()
		if subscription.begin(&subscription.nextReclaim, now, service.config.ReclaimInterval) {
			if err := service.recoverPending(subscription, assignment.consumer); err != nil {
				if subscription.ctx.Err() != nil {
					return nil
				}
				service.Logger.Error("redis streams reclaim failed for stream %s group %s: %v", subscription.stream, subscription.group, err)
				if !waitStreamsRetry(subscription.ctx, retryDelay) {
					return nil
				}
				retryDelay = nextStreamsRetry(retryDelay, service.config.RetryMaximumDelay)
				continue
			}
		}
		if service.config.TrimInterval > 0 && subscription.begin(&subscription.nextTrim, now, service.config.TrimInterval) {
			if err := service.trimAcknowledged(subscription.ctx, subscription.stream); err != nil && subscription.ctx.Err() == nil {
				service.Logger.Error("redis streams trim failed for stream %s: %v", subscription.stream, err)
			}
		}

		streams, err := service.backend.client.XReadGroup(subscription.ctx, &goredis.XReadGroupArgs{
			Group: subscription.group, Consumer: assignment.consumer,
			Streams: []string{subscription.stream, ">"},
			Count:   subscription.config.BatchSize, Block: service.config.BlockTimeout,
		}).Result()
		if errors.Is(err, goredis.Nil) {
			retryDelay = service.config.RetryMinimumDelay
			continue
		}
		if err != nil {
			if subscription.ctx.Err() != nil {
				return nil
			}
			service.Logger.Error("redis streams read failed for stream %s group %s: %v", subscription.stream, subscription.group, err)
			if !waitStreamsRetry(subscription.ctx, retryDelay) {
				return nil
			}
			retryDelay = nextStreamsRetry(retryDelay, service.config.RetryMaximumDelay)
			continue
		}
		retryDelay = service.config.RetryMinimumDelay
		var fetched []StreamsMessage
		for _, result := range streams {
			for _, raw := range result.Messages {
				if message, ok := service.message(subscription, assignment.consumer, raw, 1); ok {
					fetched = append(fetched, message)
				}
			}
		}
		service.handOff(subscription, assignment.consumer, fetched)
	}
}

func (service *StreamsService) recoverPending(subscription *streamsSubscription, consumer string) error {
	pending, err := service.backend.client.XPendingExt(subscription.ctx, &goredis.XPendingExtArgs{
		Stream: subscription.stream, Group: subscription.group,
		Idle: service.config.ReclaimAfter, Start: "-", End: "+",
		Count: subscription.config.BatchSize,
	}).Result()
	if err != nil || len(pending) == 0 {
		return err
	}
	ids := make([]string, 0, len(pending))
	attempts := make(map[string]int64, len(pending))
	for _, delivery := range pending {
		ids = append(ids, delivery.ID)
		attempts[delivery.ID] = delivery.RetryCount + 1
	}
	claimed, err := service.backend.client.XClaim(subscription.ctx, &goredis.XClaimArgs{
		Stream: subscription.stream, Group: subscription.group, Consumer: consumer,
		MinIdle: service.config.ReclaimAfter, Messages: ids,
	}).Result()
	if err != nil {
		return err
	}
	var recovered []StreamsMessage
	for _, raw := range claimed {
		attempt := attempts[raw.ID]
		if attempt > service.config.MaximumDeliveries {
			if err = service.deadLetter(subscription, consumer, raw, attempt); err != nil {
				service.Logger.Error("redis streams dead-letter failed for stream %s group %s message %s: %v", subscription.stream, subscription.group, raw.ID, err)
			}
			continue
		}
		if message, ok := service.message(subscription, consumer, raw, attempt); ok {
			recovered = append(recovered, message)
		}
	}
	service.handOff(subscription, consumer, recovered)
	return nil
}

// message builds the delivery of raw, or logs why it cannot. An entry it
// rejects stays pending and is reclaimed until it is dead-lettered.
func (service *StreamsService) message(
	subscription *streamsSubscription,
	consumer string,
	raw goredis.XMessage,
	attempts int64,
) (StreamsMessage, bool) {
	key, err := streamsValue(raw.Values[streamsKeyField])
	if err != nil {
		service.Logger.Error("redis streams message %s on %s has invalid key: %v", raw.ID, subscription.stream, err)
		return StreamsMessage{}, false
	}
	payload, err := streamsValue(raw.Values[streamsPayloadField])
	if err != nil {
		service.Logger.Error("redis streams message %s on %s has invalid payload: %v", raw.ID, subscription.stream, err)
		return StreamsMessage{}, false
	}
	if len(key) > 1024 || len(payload) > service.config.MaximumMessageBytes {
		service.Logger.Error("redis streams message %s on %s exceeds configured field bounds", raw.ID, subscription.stream)
		return StreamsMessage{}, false
	}
	return StreamsMessage{
		ID: raw.ID, Stream: subscription.stream, Group: subscription.group,
		Key: key, Attempts: attempts, Payload: json.RawMessage(payload),
		receipt: streamsReceipt{
			consumer: consumer, service: service,
			stream: subscription.stream, group: subscription.group,
			id: raw.ID, attempts: attempts,
		},
	}, true
}

// handOff passes messages to the receiver one by one. While the receiver is
// busy, it refreshes the entries not yet handed over every RefreshInterval, so
// that no reader reclaims them from this live one, and drops those another
// consumer took meanwhile. It returns early when the subscription ends; the
// entries left over stay pending and are reclaimed after ReclaimAfter.
func (service *StreamsService) handOff(subscription *streamsSubscription, consumer string, messages []StreamsMessage) {
	if len(messages) == 0 {
		return
	}
	ticker := time.NewTicker(service.config.RefreshInterval)
	defer ticker.Stop()
	for len(messages) > 0 {
		select {
		case subscription.messages <- messages[0]:
			messages = messages[1:]
		case <-ticker.C:
			messages = service.refresh(subscription, consumer, messages)
		case <-subscription.ctx.Done():
			return
		}
	}
}

// refresh resets the idle time of the messages consumer still owns and
// returns them; on an error it keeps them all and logs it.
func (service *StreamsService) refresh(subscription *streamsSubscription, consumer string, messages []StreamsMessage) []StreamsMessage {
	arguments := make([]any, 0, len(messages)+2)
	arguments = append(arguments, subscription.group, consumer)
	for _, message := range messages {
		arguments = append(arguments, message.ID)
	}
	owned, err := streamsRefreshScript.Run(subscription.ctx, service.backend.client, []string{subscription.stream}, arguments...).StringSlice()
	if err != nil {
		if subscription.ctx.Err() == nil {
			service.Logger.Error("redis streams refresh failed for stream %s group %s: %v", subscription.stream, subscription.group, err)
		}
		return messages
	}
	return slices.DeleteFunc(messages, func(message StreamsMessage) bool {
		return !slices.Contains(owned, message.ID)
	})
}

// leaveGroup deletes the reader's consumer from the group once the reader has
// stopped, unless the consumer still owns pending entries. The call outlives
// the subscription's cancellation, which is what ends the reader, and is
// bounded by BlockTimeout.
func (service *StreamsService) leaveGroup(subscription *streamsSubscription, consumer string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(subscription.ctx), service.config.BlockTimeout)
	defer cancel()
	if err := streamsLeaveScript.Run(ctx, service.backend.client, []string{subscription.stream}, subscription.group, consumer).Err(); err != nil {
		service.Logger.Warning("redis streams consumer %s did not leave group %s on %s: %v", consumer, subscription.group, subscription.stream, err)
	}
}

// trimAcknowledged deletes the entries of stream that every group has
// acknowledged: those below the oldest pending entry of a group, or below its
// last delivered entry when nothing is pending, whichever is lowest. A stream
// without groups, or with a group that has read nothing, is left alone.
func (service *StreamsService) trimAcknowledged(ctx context.Context, stream string) error {
	client := service.backend.client
	groups, err := client.XInfoGroups(ctx, stream).Result()
	if err != nil || len(groups) == 0 {
		return err
	}
	var threshold streamsPosition
	for index, group := range groups {
		bound := group.LastDeliveredID
		if group.Pending > 0 {
			summary, err := client.XPending(ctx, stream, group.Name).Result()
			if err != nil {
				return err
			}
			if summary.Count > 0 {
				bound = summary.Lower
			}
		}
		position, err := parseStreamsPosition(bound)
		if err != nil {
			return fmt.Errorf("redis: position of group %s on %s: %w", group.Name, stream, err)
		}
		if index == 0 || position.compare(threshold) < 0 {
			threshold = position
		}
	}
	if threshold == (streamsPosition{}) {
		return nil
	}
	return client.XTrimMinID(ctx, stream, threshold.String()).Err()
}

func (service *StreamsService) deadLetter(
	subscription *streamsSubscription,
	consumer string,
	raw goredis.XMessage,
	attempts int64,
) error {
	key, _ := streamsValue(raw.Values[streamsKeyField])
	payload, _ := streamsValue(raw.Values[streamsPayloadField])
	result, err := streamsDeadLetterScript.Run(
		subscription.ctx,
		service.backend.client,
		[]string{subscription.stream, subscription.stream + service.config.DeadLetterSuffix},
		subscription.group,
		raw.ID,
		consumer,
		attempts,
		key,
		payload,
	).Int64()
	if err != nil {
		return err
	}
	if result < 0 {
		return ErrStreamsDeliveryLost
	}
	if result > 0 {
		service.Logger.Warning("redis streams message %s on %s exceeded %d deliveries and moved to %s", raw.ID, subscription.stream, service.config.MaximumDeliveries, subscription.stream+service.config.DeadLetterSuffix)
	}
	return nil
}

func (service *StreamsService) finishAssignment(subscription *streamsSubscription) {
	if subscription.remaining.Add(-1) != 0 {
		return
	}
	if subscription.stopCaller != nil {
		subscription.stopCaller()
	}
	subscription.cancel()
	close(subscription.messages)
	service.mu.Lock()
	delete(service.subscriptions, subscription)
	service.reservedWorkers -= subscription.workers
	service.mu.Unlock()
}

func (service *StreamsService) shutdown() {
	service.shutdownOnce.Do(func() {
		service.mu.Lock()
		service.stopping = true
		service.cancel()
		service.pool.Close()
		service.mu.Unlock()
		service.pool.Wait()
	})
}

// streamsPosition is a stream entry id: milliseconds, then a sequence.
type streamsPosition struct {
	milliseconds uint64
	sequence     uint64
}

// parseStreamsPosition parses <milliseconds>-<sequence>; a missing sequence
// is 0, as Redis reads it.
func parseStreamsPosition(id string) (streamsPosition, error) {
	milliseconds, sequence, found := strings.Cut(id, "-")
	if !found {
		sequence = "0"
	}
	var position streamsPosition
	var err error
	if position.milliseconds, err = strconv.ParseUint(milliseconds, 10, 64); err != nil {
		return streamsPosition{}, fmt.Errorf("invalid stream id %q", id)
	}
	if position.sequence, err = strconv.ParseUint(sequence, 10, 64); err != nil {
		return streamsPosition{}, fmt.Errorf("invalid stream id %q", id)
	}
	return position, nil
}

func (position streamsPosition) compare(other streamsPosition) int {
	return cmp.Or(cmp.Compare(position.milliseconds, other.milliseconds), cmp.Compare(position.sequence, other.sequence))
}

func (position streamsPosition) String() string {
	return strconv.FormatUint(position.milliseconds, 10) + "-" + strconv.FormatUint(position.sequence, 10)
}

// hasHashTag reports whether key has a non-empty hash tag, the text between
// its first { and the next }, which alone decides its cluster slot.
func hasHashTag(key string) bool {
	_, after, found := strings.Cut(key, "{")
	if !found {
		return false
	}
	tag, _, closed := strings.Cut(after, "}")
	return closed && tag != ""
}

func newStreamsInstanceID() (string, error) {
	value := make([]byte, 8)
	if _, err := rand.Read(value); err != nil {
		return "", err
	}
	return hex.EncodeToString(value), nil
}

func validateStreamsText(field string, value string, maximum int) error {
	if value == "" {
		return fmt.Errorf("redis: stream %s is required", field)
	}
	if len(value) > maximum {
		return fmt.Errorf("redis: stream %s exceeds %d bytes", field, maximum)
	}
	return nil
}

func streamsValue(value any) (string, error) {
	switch typed := value.(type) {
	case string:
		return typed, nil
	case []byte:
		return string(typed), nil
	case nil:
		return "", errors.New("field is missing")
	default:
		return "", fmt.Errorf("field has unsupported type %T", value)
	}
}

func isGroupExists(err error) bool {
	return err != nil && strings.Contains(err.Error(), "BUSYGROUP")
}

func waitStreamsRetry(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func nextStreamsRetry(current time.Duration, maximum time.Duration) time.Duration {
	if current >= maximum/2 {
		return maximum
	}
	return current * 2
}

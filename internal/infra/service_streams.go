package infra

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/svcstream"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/logmask"
)

// ErrNoService is returned (wrapped) by SendToService when no service registered the category in gwsvc:routes.
var ErrNoService = errors.New("no svcstream consumer registered")

// presenceFailLog bounds the presence append failures (one per service per event during a Redis outage).
var presenceFailLog = log.NewLimiter(30 * time.Second)

// ServiceStreams delivers client messages and presence events to the backend services (Direction A) through
// svcstream: one Redis stream per service (gwsvc:stream:{service}), found by category in gwsvc:routes.
type ServiceStreams struct {
	redis *Redis

	// NoService counts client messages whose category has no service registered in gwsvc:routes (they are dropped).
	NoService atomic.Int64
	// StreamSendTotal / StreamSendFail count stream appends (client messages and presence events).
	StreamSendTotal atomic.Int64
	StreamSendFail  atomic.Int64
}

func NewServiceStreams(redis *Redis) *ServiceStreams {
	return &ServiceStreams{redis: redis}
}

// SendToService appends a client_message envelope to the stream of the service registered for the category (Direction A).
// A category without a registered service is counted (NoService) and returned as an error; the message is dropped.
func (s *ServiceStreams) SendToService(ctx context.Context, category string, payload []byte) error {
	routes, err := s.streamRoutes(ctx)
	if err != nil {
		return err
	}
	svc, ok := routes[category]
	if !ok {
		s.NoService.Add(1)
		return fmt.Errorf("%w for category %s", ErrNoService, category)
	}
	return s.publishStream(ctx, svc, payload)
}

// streamRoutes reads the svcstream category -> service registrations. Whether the service has an online consumer is not
// checked: messages written while a service restarts stay in its stream and are processed when it is back.
func (s *ServiceStreams) streamRoutes(ctx context.Context) (map[string]string, error) {
	if s.redis == nil || s.redis.Client == nil {
		return nil, nil
	}
	routes, _, err := svcstream.Lookup(ctx, s.redis.Client)
	if err != nil {
		return nil, fmt.Errorf("svcstream lookup: %w", err)
	}
	return routes, nil
}

func (s *ServiceStreams) publishStream(ctx context.Context, service string, payload []byte) error {
	err := svcstream.Publish(ctx, s.redis.Client, service, payload)
	s.StreamSendTotal.Add(1)
	if err != nil {
		s.StreamSendFail.Add(1)
	}
	return err
}

// filterCategoriesByEnvironment splits service categories by environment so a
// presence event reaches only the downstream services that serve the client's
// environment.
//
// Rule: whether a base category X is isolated between pre and prod depends on whether the set of registered categories
// (the keys of gwsvc:routes) contains the variant `pre-X`. A category with a pre variant (e.g. chat-call with pre-chat-call)
// is isolated; a category without one (e.g. officialAccount, group-chat)
// is a downstream shared by pre and prod, so pre clients are delivered to it too.
//
//   - pre client (environment == "pre"): keep every category with the `pre-` prefix, plus
//     the base categories that have no pre variant (shared downstreams).
//   - non-pre client: keep every category without the `pre-` prefix.
func filterCategoriesByEnvironment(categories []string, environment string) []string {
	if environment != "pre" {
		filtered := make([]string, 0, len(categories))
		for _, cat := range categories {
			if strings.HasPrefix(cat, "pre-") {
				continue
			}
			filtered = append(filtered, cat)
		}
		return filtered
	}
	preVariant := make(map[string]bool, len(categories))
	for _, cat := range categories {
		if base, ok := strings.CutPrefix(cat, "pre-"); ok {
			preVariant[base] = true
		}
	}
	filtered := make([]string, 0, len(categories))
	for _, cat := range categories {
		if strings.HasPrefix(cat, "pre-") {
			filtered = append(filtered, cat)
			continue
		}
		if preVariant[cat] {
			continue
		}
		filtered = append(filtered, cat)
	}
	return filtered
}

// SendPresenceToAll sends a presence event to every registered service whose categories match the client (Direction A).
// Flow: collect the registered categories (keys of gwsvc:routes) -> filterCategoriesByEnvironment selects by client environment
// (pre client = all pre-* + base categories without a pre variant (shared downstreams); non-pre client =
// all base categories) -> the remaining categories are mapped to their services and deduplicated, so each
// service receives one stream entry. The client version plays no part.
func (s *ServiceStreams) SendPresenceToAll(ctx context.Context, payload []byte, environment string) error {
	routes, err := s.streamRoutes(ctx)
	if err != nil {
		return err
	}
	allCategories := make([]string, 0, len(routes))
	for cat := range routes {
		allCategories = append(allCategories, cat)
	}
	categories := filterCategoriesByEnvironment(allCategories, environment)
	if len(categories) == 0 {
		// Normal when the downstream services have not registered yet (start-up) or no category matches this environment.
		log.Debugf("svcstream: no service categories match environment=%q (total=%d), skip presence broadcast", environment, len(allCategories))
		return nil
	}

	services := make(map[string]bool)
	for _, cat := range categories {
		services[routes[cat]] = true
	}
	for svc := range services {
		if err := s.publishStream(ctx, svc, payload); err != nil {
			// counted in svc_stream_fail; one line per interval
			presenceFailLog.Errorf("svcstream: presence to %s failed: %s", svc, logmask.Error(err))
		}
	}
	return nil
}

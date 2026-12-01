package reconcile

import (
	"context"
	"fmt"

	"servicefederator/internal/store"
)

type Controller struct{ store *store.Store }

func New(database *store.Store) *Controller { return &Controller{store: database} }

type Result struct {
	Applied   int              `json:"applied"`
	Blocked   int              `json:"blocked"`
	Decisions []store.Decision `json:"decisions"`
	Receipts  []store.Receipt  `json:"receipts"`
}

// ConvergenceReport pairs durable-scope convergence with the pending-message
// drain so a restart can fully re-converge in one call.
type ConvergenceReport struct {
	Subscription store.SubscriptionChange `json:"subscription"`
	Reconcile    Result                   `json:"reconcile"`
}

func (c *Controller) Run(ctx context.Context, limit int) (Result, error) {
	pending, err := c.store.PendingInbox(ctx, limit)
	if err != nil {
		return Result{}, err
	}
	var result Result
	for _, envelope := range pending {
		decision, receipt, err := c.store.ApplyInbox(ctx, envelope.PeerID, envelope.Sequence)
		if err != nil {
			result.Blocked++
			return result, fmt.Errorf("apply %s sequence %d: %w", envelope.PeerID, envelope.Sequence, err)
		}
		result.Applied++
		if decision.Key.Name != "" {
			result.Decisions = append(result.Decisions, decision)
		}
		if receipt != nil {
			result.Receipts = append(result.Receipts, *receipt)
		}
	}
	return result, nil
}

// Converge re-applies the durable subscription scope and then drains any
// inbox rows that were held by an injected fault. All operations are idempotent,
// which makes this the restart continuation path.
func (c *Controller) Converge(ctx context.Context, limit int) (ConvergenceReport, error) {
	change, err := c.store.ConvergeSubscriptions(ctx)
	if err != nil {
		return ConvergenceReport{}, err
	}
	result, err := c.Run(ctx, limit)
	if err != nil {
		return ConvergenceReport{Subscription: change}, err
	}
	return ConvergenceReport{Subscription: change, Reconcile: result}, nil
}

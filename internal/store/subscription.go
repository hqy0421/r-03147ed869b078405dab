package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"time"
)

const (
	subscriptionModeMetadata    = "subscription_mode"
	subscriptionUpdatedMetadata = "subscription_updated_at"
)

// GetSubscription reads the durable projection scope. A database without an
// explicit scope row keeps the historical behaviour and reports mode "all".
func (s *Store) GetSubscription(ctx context.Context) (Subscription, error) {
	if err := s.ensureOpen(); err != nil {
		return Subscription{}, err
	}
	mode, err := s.subscriptionMode(ctx)
	if err != nil {
		return Subscription{}, err
	}
	subscription := Subscription{Mode: mode, Namespaces: []string{}}
	if mode == SubscriptionModeExplicit {
		namespaces, err := s.subscribedNamespaces(ctx)
		if err != nil {
			return Subscription{}, err
		}
		subscription.Namespaces = namespaces
	}
	var updatedText string
	err = s.db.QueryRowContext(ctx, `SELECT value FROM metadata WHERE key=?`, subscriptionUpdatedMetadata).Scan(&updatedText)
	switch {
	case err == nil:
		subscription.UpdatedAt, err = parseDBTime(updatedText)
		if err != nil {
			return Subscription{}, err
		}
	case errors.Is(err, sql.ErrNoRows):
	default:
		return Subscription{}, fmt.Errorf("read subscription timestamp: %w", err)
	}
	return subscription, nil
}

func (s *Store) subscriptionMode(ctx context.Context) (string, error) {
	var mode string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM metadata WHERE key=?`, subscriptionModeMetadata).Scan(&mode)
	if errors.Is(err, sql.ErrNoRows) {
		return SubscriptionModeAll, nil
	}
	if err != nil {
		return "", fmt.Errorf("read subscription mode: %w", err)
	}
	if mode != SubscriptionModeExplicit {
		return SubscriptionModeAll, nil
	}
	return SubscriptionModeExplicit, nil
}

func (s *Store) subscribedNamespaces(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT namespace FROM namespace_subscriptions ORDER BY namespace`)
	if err != nil {
		return nil, fmt.Errorf("list subscribed namespaces: %w", err)
	}
	defer rows.Close()
	namespaces := []string{}
	for rows.Next() {
		var namespace string
		if err := rows.Scan(&namespace); err != nil {
			return nil, fmt.Errorf("scan subscribed namespace: %w", err)
		}
		namespaces = append(namespaces, namespace)
	}
	return namespaces, rows.Err()
}

func subscriptionModeTx(ctx context.Context, tx *sql.Tx) (string, error) {
	var mode string
	err := tx.QueryRowContext(ctx, `SELECT value FROM metadata WHERE key=?`, subscriptionModeMetadata).Scan(&mode)
	if errors.Is(err, sql.ErrNoRows) {
		return SubscriptionModeAll, nil
	}
	if err != nil {
		return "", fmt.Errorf("read subscription mode: %w", err)
	}
	if mode != SubscriptionModeExplicit {
		return SubscriptionModeAll, nil
	}
	return SubscriptionModeExplicit, nil
}

func subscribedNamespacesTx(ctx context.Context, tx *sql.Tx) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT namespace FROM namespace_subscriptions ORDER BY namespace`)
	if err != nil {
		return nil, fmt.Errorf("list subscribed namespaces: %w", err)
	}
	defer rows.Close()
	namespaces := []string{}
	for rows.Next() {
		var namespace string
		if err := rows.Scan(&namespace); err != nil {
			return nil, fmt.Errorf("scan subscribed namespace: %w", err)
		}
		namespaces = append(namespaces, namespace)
	}
	return namespaces, rows.Err()
}

func scopeIncludesTx(ctx context.Context, tx *sql.Tx, namespace string) (bool, error) {
	mode, err := subscriptionModeTx(ctx, tx)
	if err != nil {
		return false, err
	}
	if mode == SubscriptionModeAll {
		return true, nil
	}
	var count int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM namespace_subscriptions WHERE namespace=?`, namespace).Scan(&count); err != nil {
		return false, fmt.Errorf("check namespace scope: %w", err)
	}
	return count > 0, nil
}

// SetSubscription replaces the durable projection scope and converges the read
// model in the same transaction. Widening backfills active services already
// held in the durable remote view; narrowing removes out-of-scope projections
// and probe targets. Delivery sequences, inbox rows and outbox rows are never
// touched, so peer sequence numbers stay contiguous.
func (s *Store) SetSubscription(ctx context.Context, request Subscription) (SubscriptionChange, error) {
	if err := s.ensureOpen(); err != nil {
		return SubscriptionChange{}, err
	}
	mode := request.Mode
	if mode == "" {
		mode = SubscriptionModeExplicit
	}
	if mode != SubscriptionModeAll && mode != SubscriptionModeExplicit {
		return SubscriptionChange{}, fmt.Errorf("unsupported subscription mode %q", request.Mode)
	}
	namespaces := []string{}
	seen := make(map[string]struct{})
	for _, namespace := range request.Namespaces {
		if err := validateID("namespace", namespace); err != nil {
			return SubscriptionChange{}, err
		}
		if _, ok := seen[namespace]; ok {
			return SubscriptionChange{}, fmt.Errorf("invalid subscription: duplicate namespace %q", namespace)
		}
		seen[namespace] = struct{}{}
		namespaces = append(namespaces, namespace)
	}
	sort.Strings(namespaces)
	if mode == SubscriptionModeAll && len(namespaces) > 0 {
		return SubscriptionChange{}, fmt.Errorf("invalid subscription: mode %q cannot list namespaces", SubscriptionModeAll)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return SubscriptionChange{}, fmt.Errorf("begin subscription transaction: %w", err)
	}
	defer tx.Rollback()

	previousMode, err := subscriptionModeTx(ctx, tx)
	if err != nil {
		return SubscriptionChange{}, err
	}
	previous := []string{}
	if previousMode == SubscriptionModeExplicit {
		previous, err = subscribedNamespacesTx(ctx, tx)
		if err != nil {
			return SubscriptionChange{}, err
		}
	}
	now := time.Now().UTC()
	if _, err := tx.ExecContext(ctx, `INSERT INTO metadata(key,value) VALUES(?,?)
		ON CONFLICT(key) DO UPDATE SET value=excluded.value`, subscriptionModeMetadata, mode); err != nil {
		return SubscriptionChange{}, fmt.Errorf("write subscription mode: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO metadata(key,value) VALUES(?,?)
		ON CONFLICT(key) DO UPDATE SET value=excluded.value`, subscriptionUpdatedMetadata, dbTime(now)); err != nil {
		return SubscriptionChange{}, fmt.Errorf("write subscription timestamp: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM namespace_subscriptions`); err != nil {
		return SubscriptionChange{}, fmt.Errorf("reset subscription scope: %w", err)
	}
	for _, namespace := range namespaces {
		if _, err := tx.ExecContext(ctx, `INSERT INTO namespace_subscriptions(namespace,created_at,updated_at) VALUES(?,?,?)`,
			namespace, dbTime(now), dbTime(now)); err != nil {
			return SubscriptionChange{}, fmt.Errorf("write subscribed namespace %q: %w", namespace, err)
		}
	}

	change := newSubscriptionChange(mode, namespaces)
	previousSet := make(map[string]struct{}, len(previous))
	for _, namespace := range previous {
		previousSet[namespace] = struct{}{}
	}
	nextSet := make(map[string]struct{}, len(namespaces))
	for _, namespace := range namespaces {
		nextSet[namespace] = struct{}{}
	}

	// Widening: newly visible namespaces backfill from the durable remote view.
	// Switching to "all" widens to every namespace that currently has an active
	// remote export; keys that are already projected are skipped, so the
	// original scope is never re-imported.
	widened := []string{}
	if mode == SubscriptionModeAll {
		if previousMode == SubscriptionModeExplicit {
			widened, err = activeRemoteNamespacesTx(ctx, tx)
			if err != nil {
				return SubscriptionChange{}, err
			}
		}
	} else {
		for _, namespace := range namespaces {
			if _, ok := previousSet[namespace]; !ok {
				widened = append(widened, namespace)
			}
		}
	}
	for _, namespace := range widened {
		keys, err := backfillNamespaceTx(ctx, tx, namespace, now)
		if err != nil {
			return SubscriptionChange{}, err
		}
		if len(keys) > 0 {
			change.BackfilledNamespaces = append(change.BackfilledNamespaces, namespace)
			change.BackfilledKeys = append(change.BackfilledKeys, keys...)
		}
	}

	// Narrowing: projections outside the new scope disappear. Switching from
	// "all" to explicit removes every imported namespace that is not listed.
	narrowed := []string{}
	if mode == SubscriptionModeExplicit {
		if previousMode == SubscriptionModeAll {
			narrowed, err = importedNamespacesOutsideTx(ctx, tx, nextSet)
			if err != nil {
				return SubscriptionChange{}, err
			}
		} else {
			for _, namespace := range previous {
				if _, ok := nextSet[namespace]; !ok {
					narrowed = append(narrowed, namespace)
				}
			}
		}
	}
	for _, namespace := range narrowed {
		keys, err := pruneNamespaceTx(ctx, tx, namespace, now)
		if err != nil {
			return SubscriptionChange{}, err
		}
		if len(keys) > 0 {
			change.RemovedNamespaces = append(change.RemovedNamespaces, namespace)
			change.RemovedKeys = append(change.RemovedKeys, keys...)
		}
	}

	if err := tx.Commit(); err != nil {
		return SubscriptionChange{}, fmt.Errorf("commit subscription: %w", err)
	}
	return change, nil
}

// ConvergeSubscriptions repairs the read model against the durable scope
// without changing the scope itself. Every step is idempotent, so this is safe
// to run at process start and after any interrupted scope adjustment:
// in-scope active remote exports that lack a projection are backfilled, while
// imports outside an explicit scope are pruned.
func (s *Store) ConvergeSubscriptions(ctx context.Context) (SubscriptionChange, error) {
	if err := s.ensureOpen(); err != nil {
		return SubscriptionChange{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return SubscriptionChange{}, fmt.Errorf("begin convergence transaction: %w", err)
	}
	defer tx.Rollback()
	mode, err := subscriptionModeTx(ctx, tx)
	if err != nil {
		return SubscriptionChange{}, err
	}
	namespaces := []string{}
	if mode == SubscriptionModeExplicit {
		namespaces, err = subscribedNamespacesTx(ctx, tx)
		if err != nil {
			return SubscriptionChange{}, err
		}
	} else {
		namespaces, err = activeRemoteNamespacesTx(ctx, tx)
		if err != nil {
			return SubscriptionChange{}, err
		}
	}
	change := newSubscriptionChange(mode, namespaces)
	now := time.Now().UTC()
	for _, namespace := range namespaces {
		keys, err := backfillNamespaceTx(ctx, tx, namespace, now)
		if err != nil {
			return SubscriptionChange{}, err
		}
		if len(keys) > 0 {
			change.BackfilledNamespaces = append(change.BackfilledNamespaces, namespace)
			change.BackfilledKeys = append(change.BackfilledKeys, keys...)
		}
	}
	if mode == SubscriptionModeExplicit {
		scopeSet := make(map[string]struct{}, len(namespaces))
		for _, namespace := range namespaces {
			scopeSet[namespace] = struct{}{}
		}
		drifted, err := importedNamespacesOutsideTx(ctx, tx, scopeSet)
		if err != nil {
			return SubscriptionChange{}, err
		}
		for _, namespace := range drifted {
			keys, err := pruneNamespaceTx(ctx, tx, namespace, now)
			if err != nil {
				return SubscriptionChange{}, err
			}
			if len(keys) > 0 {
				change.RemovedNamespaces = append(change.RemovedNamespaces, namespace)
				change.RemovedKeys = append(change.RemovedKeys, keys...)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return SubscriptionChange{}, fmt.Errorf("commit subscription convergence: %w", err)
	}
	return change, nil
}

func newSubscriptionChange(mode string, namespaces []string) SubscriptionChange {
	return SubscriptionChange{
		Mode:                 mode,
		Namespaces:           append([]string{}, namespaces...),
		BackfilledNamespaces: []string{},
		BackfilledKeys:       []string{},
		RemovedNamespaces:    []string{},
		RemovedKeys:          []string{},
	}
}

func activeRemoteNamespacesTx(ctx context.Context, tx *sql.Tx) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT DISTINCT namespace FROM remote_exports WHERE withdrawn=0 ORDER BY namespace`)
	if err != nil {
		return nil, fmt.Errorf("list active remote namespaces: %w", err)
	}
	defer rows.Close()
	namespaces := []string{}
	for rows.Next() {
		var namespace string
		if err := rows.Scan(&namespace); err != nil {
			return nil, fmt.Errorf("scan active remote namespace: %w", err)
		}
		namespaces = append(namespaces, namespace)
	}
	return namespaces, rows.Err()
}

func importedNamespacesOutsideTx(ctx context.Context, tx *sql.Tx, scope map[string]struct{}) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT DISTINCT namespace FROM imports ORDER BY namespace`)
	if err != nil {
		return nil, fmt.Errorf("list imported namespaces: %w", err)
	}
	defer rows.Close()
	namespaces := []string{}
	for rows.Next() {
		var namespace string
		if err := rows.Scan(&namespace); err != nil {
			return nil, fmt.Errorf("scan imported namespace: %w", err)
		}
		if _, ok := scope[namespace]; !ok {
			namespaces = append(namespaces, namespace)
		}
	}
	return namespaces, rows.Err()
}

// backfillNamespaceTx projects every active display key of one namespace from
// the durable remote view. Keys that already have an import are left exactly
// as they are, so widening a scope never re-imports the original scope.
func backfillNamespaceTx(ctx context.Context, tx *sql.Tx, namespace string, now time.Time) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT DISTINCT name FROM remote_exports
		WHERE namespace=? AND withdrawn=0 ORDER BY name`, namespace)
	if err != nil {
		return nil, fmt.Errorf("list backfill candidates in %q: %w", namespace, err)
	}
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan backfill candidate: %w", err)
		}
		names = append(names, name)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close backfill candidates: %w", err)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate backfill candidates: %w", err)
	}
	projected := []string{}
	for _, name := range names {
		key := ServiceKey{Namespace: namespace, Name: name}
		var existing int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM imports WHERE namespace=? AND name=?`, namespace, name).Scan(&existing); err != nil {
			return nil, fmt.Errorf("check existing projection for %s: %w", key.String(), err)
		}
		if existing > 0 {
			continue
		}
		decision, err := reconcileTx(ctx, tx, key, now)
		if err != nil {
			return nil, err
		}
		if err := projectTx(ctx, tx, decision, now); err != nil {
			return nil, err
		}
		if len(decision.ActiveSources) == 0 {
			// Every source lost the multi-source compatibility decision, so no
			// import exists to report; a later change re-enters convergence here.
			continue
		}
		if err := writeScopeReceiptTx(ctx, tx, ReceiptKindSubscribed, key,
			"namespace entered subscription scope; projected from durable remote view", now); err != nil {
			return nil, err
		}
		projected = append(projected, key.String())
	}
	return projected, nil
}

// pruneNamespaceTx removes every projection of one namespace together with its
// endpoint ownership and probe targets. The durable remote exports and inbox
// rows are retained, so backlog messages stay acknowledged by sequence and can
// never re-enroll the namespace.
func pruneNamespaceTx(ctx context.Context, tx *sql.Tx, namespace string, now time.Time) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT name FROM imports WHERE namespace=? ORDER BY name`, namespace)
	if err != nil {
		return nil, fmt.Errorf("list pruned imports in %q: %w", namespace, err)
	}
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan pruned import: %w", err)
		}
		names = append(names, name)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close pruned imports: %w", err)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate pruned imports: %w", err)
	}
	removed := []string{}
	for _, name := range names {
		key := ServiceKey{Namespace: namespace, Name: name}
		importID := "import:" + key.String()
		// Probe keys embed the same source/epoch/endpoint tuple as endpoint
		// ownership; delete the probes before cascading removes that ownership.
		if _, err := tx.ExecContext(ctx, `DELETE FROM probes WHERE (source_cluster,service_uid,export_epoch,endpoint_uid)
			IN (SELECT source_cluster,service_uid,export_epoch,endpoint_uid FROM endpoint_sources WHERE import_id=?)`, importID); err != nil {
			return nil, fmt.Errorf("remove probe targets for %s: %w", key.String(), err)
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM imports WHERE id=?`, importID); err != nil {
			return nil, fmt.Errorf("remove out-of-scope import %s: %w", key.String(), err)
		}
		if err := writeScopeReceiptTx(ctx, tx, ReceiptKindUnsubscribed, key,
			"namespace left subscription scope; projection and probe targets removed", now); err != nil {
			return nil, err
		}
		removed = append(removed, key.String())
	}
	return removed, nil
}

func writeScopeReceiptTx(ctx context.Context, tx *sql.Tx, kind string, key ServiceKey, detail string, now time.Time) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO receipts(kind,source_cluster,service_uid,epoch,sequence,namespace,name,detail,created_at)
		VALUES(?,?,?,?,?,?,?,?,?)`, kind, "", "", 0, 0, key.Namespace, key.Name, detail, dbTime(now)); err != nil {
		return fmt.Errorf("write %s receipt: %w", kind, err)
	}
	return nil
}

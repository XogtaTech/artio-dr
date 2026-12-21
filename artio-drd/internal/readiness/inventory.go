package readiness

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"
)

// ConditionInventory blocks a dataset whose tables on the primary could not
// be listed. No waiver covers it: it says nothing was checked, not that
// something is known to be missing.
const ConditionInventory = "inventory"

// Inventory is the primary metastore's view of one dataset, read when a
// report is built: every table the dataset covers (its globs expanded, or
// every table of its database), and which of them are Hive ACID tables.
//
// It is what lets the first readiness check find a table the replication
// filter leaves out, or a Hive ACID table that existed before replication
// began and so never produced an event, without waiting for a reconciliation.
type Inventory struct {
	At     time.Time `json:"at"`
	Tables []string  `json:"tables,omitempty"`
	ACID   []string  `json:"acid,omitempty"`
	// Error says why the listing failed; such an inventory blocks.
	Error string `json:"error,omitempty"`
}

// TakeInventory lists the dataset's tables on the primary and reads each one
// to tell a Hive ACID table apart. A table dropped between the listing and
// the read is left out.
func TakeInventory(ctx context.Context, primary Metastore, dataset Dataset, now time.Time) Inventory {
	inventory := Inventory{At: now.UTC()}
	if primary == nil {
		inventory.Error = "no primary metastore is configured (artio.dr.primary.hms)"
		return inventory
	}
	tables, err := tablesOf(ctx, primary, dataset)
	if err != nil {
		inventory.Error = "list primary tables: " + err.Error()
		return inventory
	}
	database := strings.ToLower(dataset.Database)
	for _, table := range tables {
		info, err := primary.Table(ctx, database, table)
		if err != nil {
			return Inventory{At: inventory.At, Error: fmt.Sprintf("read primary table %s.%s: %v", database, table, err)}
		}
		if !info.Exists {
			continue
		}
		inventory.Tables = append(inventory.Tables, table)
		if info.transactional() {
			inventory.ACID = append(inventory.ACID, table)
		}
	}
	return inventory
}

// TakeInventories inventories every dataset.
func TakeInventories(ctx context.Context, primary Metastore, datasets []Dataset, now time.Time) map[string]Inventory {
	inventories := make(map[string]Inventory, len(datasets))
	for _, dataset := range datasets {
		inventories[dataset.Name] = TakeInventory(ctx, primary, dataset, now)
	}
	return inventories
}

// tablesOf lists the dataset's tables in a metastore, lower-cased and sorted.
func tablesOf(ctx context.Context, metastore Metastore, dataset Dataset) ([]string, error) {
	names, err := metastore.TableNames(ctx, strings.ToLower(dataset.Database))
	if err != nil {
		return nil, err
	}
	var tables []string
	for _, name := range names {
		name = strings.ToLower(name)
		if dataset.Covers(dataset.Database, name) {
			tables = append(tables, name)
		}
	}
	sort.Strings(tables)
	return tables, nil
}

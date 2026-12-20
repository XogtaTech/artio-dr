package hmsthrift

import (
	"context"
	"errors"
	"fmt"
)

// Table is what recovery-readiness reconciliation reads of a metastore table.
// Only the fields it compares are decoded; the rest of the struct is skipped.
type Table struct {
	Database   string
	Name       string
	Location   string
	TableType  string
	Parameters map[string]string
}

// ErrNoSuchTable reports a get_table answered with NoSuchObjectException.
var ErrNoSuchTable = errors.New("hmsthrift: no such table")

// GetTables lists a database's table names matching a metastore pattern ("*"
// for all). get_tables is served by Hive 3.1 and 4.
func (client *Client) GetTables(ctx context.Context, database, pattern string) ([]string, error) {
	client.mu.Lock()
	defer client.mu.Unlock()
	r, err := client.call(ctx, "get_tables", func(w *writer) {
		w.writeFieldBegin(typeString, 1)
		w.writeString(database)
		w.writeFieldBegin(typeString, 2)
		w.writeString(pattern)
		w.writeFieldStop()
	})
	if err != nil {
		return nil, err
	}
	var names []string
	err = client.readResult(r, func(res *reader, fieldType byte) error {
		names, err = readStringList(res, fieldType)
		return err
	})
	if err != nil {
		_ = client.dropLocked()
		return nil, fmt.Errorf("hmsthrift: get_tables %s: %w", database, err)
	}
	return names, nil
}

// GetPartitionNames lists a table's partition names; max -1 returns all of
// them.
func (client *Client) GetPartitionNames(ctx context.Context, database, table string, max int16) ([]string, error) {
	client.mu.Lock()
	defer client.mu.Unlock()
	r, err := client.call(ctx, "get_partition_names", func(w *writer) {
		w.writeFieldBegin(typeString, 1)
		w.writeString(database)
		w.writeFieldBegin(typeString, 2)
		w.writeString(table)
		w.writeFieldBegin(typeI16, 3)
		w.writeI16(max)
		w.writeFieldStop()
	})
	if err != nil {
		return nil, err
	}
	var names []string
	err = client.readResult(r, func(res *reader, fieldType byte) error {
		names, err = readStringList(res, fieldType)
		return err
	})
	if err != nil {
		_ = client.dropLocked()
		return nil, fmt.Errorf("hmsthrift: get_partition_names %s.%s: %w", database, table, err)
	}
	return names, nil
}

// GetTable reads one table. A table that does not exist is ErrNoSuchTable.
//
// get_table's NoSuchObjectException arrives in result field 2, and its text
// ("db.t table not found") is not one the replay classifier recognises, so
// the field is decided here, from the wire, rather than from the message.
func (client *Client) GetTable(ctx context.Context, database, table string) (Table, error) {
	client.mu.Lock()
	defer client.mu.Unlock()
	r, err := client.call(ctx, "get_table", func(w *writer) {
		w.writeFieldBegin(typeString, 1)
		w.writeString(database)
		w.writeFieldBegin(typeString, 2)
		w.writeString(table)
		w.writeFieldStop()
	})
	if err != nil {
		return Table{}, err
	}
	var result Table
	var missing bool
	err = func() error {
		for {
			fieldType, id, err := r.readFieldBegin()
			if err != nil {
				return err
			}
			if fieldType == typeStop {
				return nil
			}
			switch {
			case id == 0 && fieldType == typeStruct:
				if result, err = readTable(r); err != nil {
					return err
				}
			case id == 2:
				missing = true
				if err := r.skipValue(fieldType); err != nil {
					return err
				}
			case id == 0:
				return fmt.Errorf("%w: get_table success field is type %d", errProtocol, fieldType)
			default:
				message, err := readExceptionMessage(r, fieldType)
				if err != nil {
					return err
				}
				if err := drainStruct(r); err != nil {
					return err
				}
				return classifyMetastoreException(id, message)
			}
		}
	}()
	if err != nil {
		_ = client.dropLocked()
		return Table{}, fmt.Errorf("hmsthrift: get_table %s.%s: %w", database, table, err)
	}
	if missing {
		return Table{}, fmt.Errorf("%w: %s.%s", ErrNoSuchTable, database, table)
	}
	return result, nil
}

// readTable decodes the Table fields reconciliation uses:
//
//	1: string tableName, 2: string dbName, 7: StorageDescriptor sd
//	(2: string location), 9: map<string,string> parameters,
//	12: string tableType
func readTable(r *reader) (Table, error) {
	var table Table
	for {
		fieldType, id, err := r.readFieldBegin()
		if err != nil {
			return table, err
		}
		if fieldType == typeStop {
			return table, nil
		}
		switch {
		case id == 1 && fieldType == typeString:
			table.Name, err = r.readString()
		case id == 2 && fieldType == typeString:
			table.Database, err = r.readString()
		case id == 7 && fieldType == typeStruct:
			table.Location, err = readStorageLocation(r)
		case id == 9 && fieldType == typeMap:
			table.Parameters, err = readStringMap(r)
		case id == 12 && fieldType == typeString:
			table.TableType, err = r.readString()
		default:
			err = r.skipValue(fieldType)
		}
		if err != nil {
			return table, err
		}
	}
}

func readStorageLocation(r *reader) (string, error) {
	location := ""
	for {
		fieldType, id, err := r.readFieldBegin()
		if err != nil {
			return location, err
		}
		if fieldType == typeStop {
			return location, nil
		}
		if id == 2 && fieldType == typeString {
			if location, err = r.readString(); err != nil {
				return location, err
			}
			continue
		}
		if err := r.skipValue(fieldType); err != nil {
			return location, err
		}
	}
}

func readStringList(r *reader, fieldType byte) ([]string, error) {
	if fieldType != typeList {
		return nil, fmt.Errorf("%w: expected a list, got type %d", errProtocol, fieldType)
	}
	elemType, err := r.readByte()
	if err != nil {
		return nil, err
	}
	size, err := r.readI32()
	if err != nil {
		return nil, err
	}
	if size < 0 {
		return nil, fmt.Errorf("%w: negative list size", errProtocol)
	}
	if elemType != typeString {
		for i := int32(0); i < size; i++ {
			if err := r.skipValue(elemType); err != nil {
				return nil, err
			}
		}
		return nil, fmt.Errorf("%w: expected a list of strings, got type %d", errProtocol, elemType)
	}
	values := make([]string, 0, min(int(size), 1<<16))
	for i := int32(0); i < size; i++ {
		value, err := r.readString()
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, nil
}

func readStringMap(r *reader) (map[string]string, error) {
	keyType, err := r.readByte()
	if err != nil {
		return nil, err
	}
	valueType, err := r.readByte()
	if err != nil {
		return nil, err
	}
	size, err := r.readI32()
	if err != nil {
		return nil, err
	}
	if size < 0 {
		return nil, fmt.Errorf("%w: negative map size", errProtocol)
	}
	values := map[string]string{}
	for i := int32(0); i < size; i++ {
		if keyType != typeString || valueType != typeString {
			if err := r.skipValue(keyType); err != nil {
				return nil, err
			}
			if err := r.skipValue(valueType); err != nil {
				return nil, err
			}
			continue
		}
		key, err := r.readString()
		if err != nil {
			return nil, err
		}
		value, err := r.readString()
		if err != nil {
			return nil, err
		}
		values[key] = value
	}
	return values, nil
}

package sqlstorage

import (
	"context"
	"strings"

	sq "github.com/Masterminds/squirrel"
	"github.com/devlikeapro/gows/storage"
	"github.com/jmoiron/sqlx"
)

func init() {
	// Postgres and SqLite use $1, $2, ... placeholders
	sq.StatementBuilder = sq.StatementBuilder.PlaceholderFormat(sq.Dollar)
}

type Mapper[Entity any] interface {
	ToFields(*Entity) map[string]interface{}
	Marshal(*Entity) ([]byte, error)
	Unmarshal([]byte, *Entity) error
}

type EntityRepository[Entity any] struct {
	db         *sqlx.DB
	table      Table
	mapper     Mapper[Entity]
	onConflict string
}

func NewEntityRepository[Entity any](
	db *sqlx.DB,
	table Table,
	mapper Mapper[Entity],
) *EntityRepository[Entity] {
	return &EntityRepository[Entity]{
		db:         db,
		table:      table,
		mapper:     mapper,
		onConflict: onConflictDoUpdate(table.OnConflict, table.UpdateOnConflict),
	}
}

func onConflictSetClause(fields []string) string {
	var set []string
	for _, f := range fields {
		set = append(set, f+" = EXCLUDED."+f)
	}
	return strings.Join(set, ", ")
}
func onConflictInner(fields []string) string {
	return strings.Join(fields, ", ")
}

func onConflictDoUpdate(conflictFields []string, setFields []string) string {
	if len(conflictFields) == 0 {
		return ""
	}
	on := onConflictInner(conflictFields)
	set := onConflictSetClause(setFields)
	return "ON CONFLICT (" + on + ") DO UPDATE SET " + set
}

func (kv *EntityRepository[Entity]) UpsertOne(entity *Entity) error {
	fields := kv.mapper.ToFields(entity)
	columns := kv.table.Columns
	data, err := kv.mapper.Marshal(entity)
	if err != nil {
		return err
	}
	fields["data"] = string(data)
	values := make([]interface{}, 0, len(columns))
	for _, c := range columns {
		values = append(values, fields[c])
	}
	sql := sq.Insert(kv.table.Name).Columns(columns...).Values(values...)
	sql = sql.Suffix(kv.onConflict)
	query, args, err := sql.ToSql()
	if err != nil {
		return err
	}
	_, err = kv.db.Exec(query, args...)
	return err
}

func (kv *EntityRepository[Entity]) AllBy(conditions []sq.Sqlizer) (entities []*Entity, err error) {
	return kv.FilterBy(conditions, make([]storage.Sort, 0), storage.Pagination{Offset: 0, Limit: 0})
}

func (kv *EntityRepository[Entity]) FilterBy(
	conditions []sq.Sqlizer,
	sort []storage.Sort,
	pagination storage.Pagination,
) (entities []*Entity, err error) {
	return kv.FilterByContext(context.Background(), conditions, sort, pagination)
}

func (kv *EntityRepository[Entity]) FilterByContext(ctx context.Context, conditions []sq.Sqlizer, sort []storage.Sort, pagination storage.Pagination) ([]*Entity, error) {
	sql := sq.Select(kv.table.DataField).From(kv.table.Name)
	for _, cond := range conditions {
		sql = sql.Where(cond)
	}
	return kv.RetrieveContext(ctx, sql, pagination, sort)
}

func (kv *EntityRepository[Entity]) Retrieve(sql sq.SelectBuilder, pagination storage.Pagination, sort []storage.Sort) (entities []*Entity, err error) {
	return kv.RetrieveContext(context.Background(), sql, pagination, sort)
}

func pageQuery(sql sq.SelectBuilder, pagination storage.Pagination, sort []storage.Sort) (string, []any, error) {
	if pagination.Limit > 0 {
		sql = sql.Limit(pagination.Limit)
	}
	if pagination.Offset > 0 {
		sql = sql.Offset(pagination.Offset)
	}
	for _, s := range sort {
		sql = sql.OrderByClause(s.Field + " " + string(s.Order))
	}
	return sql.ToSql()
}

func (kv *EntityRepository[Entity]) RetrieveContext(ctx context.Context, sql sq.SelectBuilder, pagination storage.Pagination, sort []storage.Sort) (entities []*Entity, err error) {
	query, args, err := pageQuery(sql, pagination, sort)
	if err != nil {
		return nil, err
	}
	var data []string
	err = kv.db.SelectContext(ctx, &data, query, args...)
	if err != nil {
		return nil, err
	}
	for _, d := range data {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var entity Entity
		err = kv.mapper.Unmarshal([]byte(d), &entity)
		if err != nil {
			return nil, err
		}
		entities = append(entities, &entity)
	}
	return entities, nil
}

func (kv *EntityRepository[Entity]) GetBy(conditions []sq.Sqlizer) (entity *Entity, err error) {
	entities, err := kv.FilterBy(conditions, make([]storage.Sort, 0), storage.Pagination{Offset: 0, Limit: 1})
	if err != nil {
		return nil, err
	}
	if len(entities) == 0 {
		return nil, storage.ErrNotFound
	}
	return entities[0], nil
}

func (kv *EntityRepository[Entity]) GetById(id string) (entity *Entity, err error) {
	return kv.GetBy([]sq.Sqlizer{sq.Eq{"id": id}})
}

func (kv *EntityRepository[Entity]) DeleteBy(conditions []sq.Sqlizer) error {
	sql := sq.Delete(kv.table.Name)
	for _, cond := range conditions {
		sql = sql.Where(cond)
	}
	query, args, err := sql.ToSql()
	if err != nil {
		return err
	}
	_, err = kv.db.Exec(query, args...)
	return err
}

func (kv *EntityRepository[Entity]) DeleteById(id string) error {
	return kv.DeleteBy([]sq.Sqlizer{sq.Eq{"id": id}})
}

func (kv *EntityRepository[Entity]) DeleteAll() error {
	conditions := make([]sq.Sqlizer, 0)
	return kv.DeleteBy(conditions)
}

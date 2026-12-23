package gorm

import (
	"database/sql/driver"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"time"
)

type opengauss struct {
	commonDialect
}

func init() {
	RegisterDialect("opengauss", &opengauss{})
}

// Opt in per connection for schemas with lowercase physical identifiers.
// Do not change cached model metadata: a model can be used by other dialects.
// Explicit SQL and user-supplied projections do not go through Scope.Quote.
func (scope *Scope) lowercaseOpenGauss() bool {
	if scope.db == nil || scope.db.dialect == nil || scope.Dialect().GetName() != "opengauss" {
		return false
	}
	enabled, _ := scope.Get("gorm:opengauss_lowercase_identifiers")
	return enabled == true
}

// A field marked gorm:"-" can still be a scan target. When its column
// matches a unique persisted primary key, always use that key for the
// physical column, regardless of field declaration order.
func openGaussShadowedKey(fields []*Field, ignored *Field) *Field {
	var key *Field
	for _, f := range fields {
		if f.IsNormal && !f.IsIgnored && strings.EqualFold(f.DBName, ignored.DBName) {
			if key != nil || !f.IsPrimaryKey {
				return nil
			}
			key = f
		}
	}
	return key
}

// If an ID was ignored or several fields map to id, dropping its
// predicate could broaden even a write with an explicit WHERE clause.
func (scope *Scope) unresolvedOpenGaussID() bool {
	if !scope.lowercaseOpenGauss() {
		return false
	}
	keys := scope.GetModelStruct().PrimaryFields
	// A real ID takes precedence over ignored fields with the same name.
	// An ignored ID alone must never stand in for an empty real key.
	if len(keys) != 0 {
		hasID := false
		for _, key := range keys {
			if strings.EqualFold(key.DBName, "id") {
				hasID = true
				break
			}
		}
		if !hasID || scope.hasPrimaryCondition() {
			return false
		}
	}
	for _, f := range scope.Fields() {
		if strings.EqualFold(f.DBName, "id") && (len(keys) == 0 || f.IsIgnored) {
			scope.requireWhere = true
			if f.Field.IsValid() && !f.IsBlank {
				scope.Err(fmt.Errorf("gorm: unresolved primary key for column %q", f.DBName))
				return true
			}
		}
	}
	return false
}

// A populated ordinary ID used to mask an empty composite primary key.
// In that case require an actual predicate, even for Where(emptyMap).
func (scope *Scope) nonPrimaryID() bool {
	if len(scope.GetModelStruct().PrimaryFields) < 2 {
		return false
	}
	// Inspect the original fields, not the resolved column (which may
	// deliberately prefer the persisted key over an ignored field).
	for _, f := range scope.Fields() {
		if !f.IsPrimaryKey && !f.IsBlank && strings.EqualFold(f.DBName, "id") {
			return true
		}
	}
	return false
}

// Both Updates and SetColumn must leave the original key in the model
// until WHERE has been built. FirstOrInit has no update interface.
func (scope *Scope) deferOpenGaussKey() bool {
	if !scope.lowercaseOpenGauss() {
		return false
	}
	_, updating := scope.InstanceGet("gorm:update_interface")
	if updating {
		scope.rekey = true
	}
	return updating
}

// Resolve all targets before mutating the model. A Go field and two different
// spellings of its column can otherwise overwrite each other in map order.
func (scope *Scope) validateOpenGaussUpdate(attrs map[string]interface{}, model bool) error {
	if len(attrs) < 2 {
		return nil
	}
	seen := make(map[string]bool, len(attrs))
	for key := range attrs {
		column := key
		if model {
			if field, ok := scope.FieldByName(key); ok {
				if !scope.changeableField(field) {
					continue
				}
				column = field.DBName
			}
		}
		column = strings.ToLower(column)
		if seen[column] {
			return fmt.Errorf("gorm: duplicate update column %q", column)
		}
		seen[column] = true
	}
	return nil
}

type openGaussKey struct {
	field    *Field
	original interface{}
}

// Keep the key values independent of mutable pointer and byte-slice fields.
func (scope *Scope) rememberOpenGaussKeys() {
	if scope.IndirectValue().Kind() != reflect.Struct {
		return
	}
	for _, field := range scope.PrimaryFields() {
		scope.rememberOpenGaussKey(field)
	}
}

func (scope *Scope) rememberOpenGaussKey(field *Field) {
	key := field.Field
	switch key.Kind() {
	case reflect.Ptr:
		if !key.IsNil() {
			copy := reflect.New(key.Type().Elem())
			copy.Elem().Set(key.Elem())
			key = copy
		}
	case reflect.Slice:
		if !key.IsNil() {
			cloned := reflect.MakeSlice(key.Type(), key.Len(), key.Len())
			reflect.Copy(cloned, key)
			key = cloned
		}
	}
	scope.originalKeys = append(scope.originalKeys, openGaussKey{field, key.Interface()})
}

// Hooks may change the model directly, including in Save where there is no
// update map. Never let a hook change or erase the row selector.
func (scope *Scope) restoreOpenGaussKeys(checkHook bool) {
	// A repeated child reference must end up with its earliest value.
	for i := len(scope.originalKeys) - 1; i >= 0; i-- {
		key := scope.originalKeys[i]
		field := key.field
		if !reflect.DeepEqual(key.original, field.Field.Interface()) {
			scope.Err(field.Set(key.original))
			if checkHook {
				scope.Err(fmt.Errorf("gorm: write hook changed primary key %q", field.DBName))
			}
		}
		// A hook can undo SetColumn by assigning the original value
		// directly, leaving the cached blank flag out of date.
		field.IsBlank = isBlank(field.Field)
	}
}

// Field.Set uses reflect.Convert, which can silently truncate 257 to uint8(1).
// Compare the driver values before passing a new key to a parent or child.
func checkedOpenGaussKey(field *StructField, value interface{}, bound driver.Value) (Field, error) {
	if field == nil {
		return Field{}, fmt.Errorf("gorm: missing association key")
	}
	next := Field{StructField: field, Field: reflect.New(field.Struct.Type).Elem()}
	if err := next.Set(value); err != nil {
		return Field{}, err
	}
	propagated, err := driver.DefaultParameterConverter.ConvertValue(next.Field.Interface())
	if err == nil && !reflect.DeepEqual(bound, propagated) {
		err = fmt.Errorf("gorm: lossy conversion for key %q", field.DBName)
	}
	return next, err
}

// Validate key propagation before executing SQL, including inside a caller's
// transaction. Keep the live model unchanged until the UPDATE succeeds.
func (scope *Scope) prepareOpenGaussKeys(updates map[string]interface{}) func() {
	pending := make(map[*Field]Field)
	for _, field := range scope.PrimaryFields() {
		value, changed := updates[field.DBName]
		if !changed {
			continue
		}
		if _, expr := value.(*SqlExpr); expr || !field.Field.CanSet() {
			// No Go value is available for a subsequent association save.
			pending[field] = Field{}
			continue
		}
		bound, err := driver.DefaultParameterConverter.ConvertValue(value)
		if scope.Err(err) != nil {
			return nil
		}
		next, err := checkedOpenGaussKey(field.StructField, value, bound)
		if scope.Err(err) != nil {
			return nil
		}
		updates[field.DBName] = bound
		pending[field] = next
	}
	if scope.Err(scope.checkOpenGaussReferences(pending)) != nil {
		return nil
	}
	return func() {
		if scope.HasError() || scope.db.RowsAffected == 0 {
			return
		}
		for target, next := range pending {
			if next.Field.IsValid() {
				target.Field.Set(next.Field)
				target.IsBlank = next.IsBlank
			}
		}
	}
}

// saveAfterAssociationsCallback copies every component, even if the UPDATE
// changed only one. Check the actual source and destination of each copy.
func (scope *Scope) checkOpenGaussReferences(pending map[*Field]Field) error {
	for _, related := range scope.Fields() {
		_, _, reference, rel := saveAssociationCheck(scope, related)
		if !reference || rel == nil || rel.Kind == "belongs_to" || (related.Field.Kind() == reflect.Slice && related.Field.Len() == 0) {
			continue
		}
		if rel.JoinTableHandler != nil {
			for _, next := range pending {
				if !next.Field.IsValid() {
					return fmt.Errorf("gorm: cannot propagate primary key to join table")
				}
			}
			continue
		}
		child := scope.New(related.Field.Interface())
		for i, name := range rel.AssociationForeignDBNames {
			source, ok := scope.FieldByName(name)
			if !ok {
				continue
			}
			value := source.Field
			if next, changed := pending[source]; changed {
				value = next.Field
			}
			if !value.IsValid() {
				return fmt.Errorf("gorm: cannot propagate primary key %q to associations", name)
			}
			fk := getForeignField(rel.ForeignFieldNames[i], child.GetStructFields())
			if fk != nil && fk.Struct.Type == value.Type() {
				continue
			}
			bound, err := driver.DefaultParameterConverter.ConvertValue(value.Interface())
			if err != nil {
				return err
			}
			if _, err := checkedOpenGaussKey(fk, value.Interface(), bound); err != nil {
				return err
			}
		}
	}
	return nil
}

// ORDER BY refers to quoted output names verbatim. Only recognize a simple
// identifier with optional sort modifiers; leave arbitrary SQL untouched.
var openGaussOrderName = regexp.MustCompile(`(?i)^([a-z0-9_]+)((?:\s+(?:asc|desc))?(?:\s+nulls\s+(?:first|last))?)$`)
var openGaussProjectionToken = regexp.MustCompile(`(?s)^(?:\s+|--[^\r\n]*|/\*.*?\*/|'(?:''|[^'])*'|"(?:""|[^"])*"|\$(?:[a-zA-Z_]\w*)?\$|[a-zA-Z0-9_]+|.)`)

func (scope *Scope) quotedProjection(order string) (string, bool) {
	if scope.Search.selects == nil || !scope.lowercaseOpenGauss() {
		return "", false
	}
	match := openGaussOrderName.FindStringSubmatch(order)
	if match == nil {
		return "", false
	}
	var items []string
	switch query := scope.Search.selects["query"].(type) {
	case string:
		items = []string{query}
	case []string:
		items = query
	}
	if scope.expandedProjection != "" {
		items = []string{scope.expandedProjection}
	}
	quoted := scope.Dialect().Quote(match[1])
	for _, item := range items {
		if !strings.Contains(item, quoted) {
			continue
		}
		// Only the last non-comment token of a top-level projection can
		// supply its name. Ignore commas in literals and subqueries.
		depth, last := 0, ""
		for len(item) > 0 {
			token := openGaussProjectionToken.FindString(item)
			item = item[len(token):]
			switch {
			case strings.TrimSpace(token) == "", strings.HasPrefix(token, "--"), strings.HasPrefix(token, "/*"):
				continue
			case token[0] == '$' && len(token) > 1:
				if end := strings.Index(item, token); end >= 0 {
					item = item[end+len(token):]
				}
			case token == "(":
				depth++
			case token == ")":
				depth--
			case token == "," && depth == 0 && last == quoted:
				return quoted + match[2], true
			}
			if depth == 0 {
				last = token
			}
		}
		if depth == 0 && last == quoted {
			return quoted + match[2], true
		}
	}
	return "", false
}

func (opengauss) GetName() string {
	return "opengauss"
}

func (opengauss) BindVar(i int) string {
	return fmt.Sprintf("$%v", i)
}

func (s *opengauss) DataTypeOf(field *StructField) string {
	var dataValue, sqlType, size, additionalType = ParseFieldStructForDialect(field, s)

	if sqlType == "" {
		switch dataValue.Kind() {
		case reflect.Bool:
			sqlType = "boolean"

		case reflect.Int8, reflect.Int16, reflect.Uint8, reflect.Uint16:
			if s.fieldCanAutoIncrement(field) {
				field.TagSettingsSet("AUTO_INCREMENT", "AUTO_INCREMENT")
				sqlType = "smallserial"
			} else {
				sqlType = "smallint"
			}

		case reflect.Int, reflect.Int32, reflect.Uint, reflect.Uintptr:
			if s.fieldCanAutoIncrement(field) {
				field.TagSettingsSet("AUTO_INCREMENT", "AUTO_INCREMENT")
				sqlType = "serial"
			} else {
				sqlType = "integer"
			}
		case reflect.Int64, reflect.Uint32, reflect.Uint64:
			if s.fieldCanAutoIncrement(field) {
				field.TagSettingsSet("AUTO_INCREMENT", "AUTO_INCREMENT")
				sqlType = "bigserial"
			} else {
				sqlType = "bigint"
			}
		case reflect.Float32, reflect.Float64:
			sqlType = "numeric"

		case reflect.String:
			if _, ok := field.TagSettingsGet("SIZE"); !ok {
				size = 0 // if SIZE haven't been set, use `text` as the default type, as there are no performance different
			}

			if size > 0 && size < 65532 {
				sqlType = fmt.Sprintf("varchar(%d)", size)
			} else {
				sqlType = "text"
			}
		case reflect.Struct:
			if _, ok := dataValue.Interface().(time.Time); ok {
				sqlType = "timestamp with time zone"
			}
		case reflect.Map:
			if dataValue.Type().Name() == "Hstore" {
				sqlType = "hstore"
			}
		default:
			if IsByteArrayOrSlice(dataValue) {
				sqlType = "bytea"

				if isUUID(dataValue) {
					sqlType = "uuid"
				}

				if isJSON(dataValue) {
					sqlType = "jsonb"
				}
			}
		}
	}

	if sqlType == "" {
		panic(fmt.Sprintf("invalid sql type %s (%s) for opengauss", dataValue.Type().Name(), dataValue.Kind().String()))
	}

	if strings.TrimSpace(additionalType) == "" {
		return sqlType
	}

	return fmt.Sprintf("%v %v", sqlType, additionalType)
}

func (s opengauss) HasIndex(tableName string, indexName string) bool {
	var count int
	s.db.QueryRow("SELECT count(*) FROM pg_indexes WHERE tablename = $1 AND indexname = $2 AND schemaname = CURRENT_SCHEMA()", tableName, indexName).Scan(&count)
	return count > 0
}

func (s opengauss) HasForeignKey(tableName string, foreignKeyName string) bool {
	var count int
	s.db.QueryRow("SELECT count(pc.conname) FROM PG_CATALOG.PG_CONSTRAINT pc JOIN PG_CATALOG.PG_CLASS tc ON pc.CONRELID = tc.OID JOIN PG_CATALOG.PG_NAMESPACE ns ON tc.RELNAMESPACE = ns.OID WHERE ns.NSPNAME = CURRENT_SCHEMA() AND tc.RELNAME = $1 AND pc.CONNAME = $2 AND pc.CONTYPE = 'f'", tableName, foreignKeyName).Scan(&count)

	return count > 0
}

func (s opengauss) HasTable(tableName string) bool {
	var count int
	s.db.QueryRow("SELECT count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relname = $1 AND n.nspname = CURRENT_SCHEMA()", tableName).Scan(&count)

	return count > 0
}

func (s opengauss) HasColumn(tableName string, columnName string) bool {
	var count int
	s.db.QueryRow("SELECT count(*) FROM PG_CATALOG.PG_CLASS c JOIN PG_CATALOG.PG_ATTRIBUTE a ON c.OID = a.attrelid WHERE c.relname = $1 AND a.attname = $2", tableName, columnName).Scan(&count)

	return count > 0
}

// Restrict folded migration checks to the schema where HasTable found the table.
func (s opengauss) hasCurrentColumn(tableName string, columnName string) bool {
	var count int
	s.db.QueryRow(`SELECT count(*) FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
		WHERE n.nspname = CURRENT_SCHEMA() AND c.relname = $1 AND a.attname = $2
		AND a.attnum > 0 AND NOT a.attisdropped`, tableName, columnName).Scan(&count)

	return count > 0
}

func (s opengauss) CurrentDatabase() (name string) {
	s.db.QueryRow("SELECT CURRENT_DATABASE()").Scan(&name)
	return
}

func (s opengauss) LastInsertIDOutputInterstitial(tableName, key string, columns []string) string {
	return ""
}

func (s opengauss) LastInsertIDReturningSuffix(tableName, key string) string {
	return fmt.Sprintf("RETURNING %v.%v", tableName, key)
}

func (opengauss) SupportLastInsertID() bool {
	return false
}

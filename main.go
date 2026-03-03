package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

type modeType string

type stageType string

const (
	modeWide modeType = "wide"
	modeJSON modeType = "json"

	stageSchema stageType = "schema"
	stageImport stageType = "import"
	stageBoth   stageType = "both"
)

type fieldType int

const (
	fieldUnknown fieldType = iota
	fieldInt
	fieldFloat
	fieldBool
	fieldString
)

type parsedLine struct {
	measurement string
	tags        map[string]string
	fields      map[string]interface{}
	timestamp   int64
	hasFields   bool
	hasTime     bool
}

type schemaInfo struct {
	tags   map[string]struct{}
	fields map[string]fieldType
}

type schemaCache struct {
	Tags      []string          `json:"tags"`
	Fields    map[string]string `json:"fields"`
	CreatedAt string            `json:"created_at"`
	Source    string            `json:"source"`
}

type config struct {
	filePath    string
	mode        modeType
	stage       stageType
	batchSize   int
	chHost      string
	chPort      int
	chUser      string
	chPassword  string
	chDatabase  string
	table       string
	timeType    string
	engine      string
	partitionBy string
	orderBy     string
	executeDDL  bool
	noPrompt    bool
	readTimeout time.Duration
}

type rawConfig struct {
	FilePath    string `json:"file_path"`
	Mode        string `json:"mode"`
	Stage       string `json:"stage"`
	BatchSize   int    `json:"batch_size"`
	CHHost      string `json:"ch_host"`
	CHPort      int    `json:"ch_port"`
	CHUser      string `json:"ch_user"`
	CHPassword  string `json:"ch_password"`
	CHDatabase  string `json:"ch_database"`
	Table       string `json:"table"`
	TimeType    string `json:"time_type"`
	Engine      string `json:"engine"`
	PartitionBy string `json:"partition_by"`
	OrderBy     string `json:"order_by"`
	ExecuteDDL  bool   `json:"execute_ddl"`
	NoPrompt    bool   `json:"no_prompt"`
	ReadTimeout string `json:"read_timeout"`
}

func main() {
	configPath := parseConfigPath()
	cfg, err := loadConfig(configPath)
	if err != nil {
		fatalf("config load failed: %v", err)
	}

	logf("Starting import: mode=%s stage=%s file=%s table=%s db=%s", cfg.mode, cfg.stage, cfg.filePath, cfg.table, cfg.chDatabase)

	conn, err := connectClickHouse(cfg)
	if err != nil {
		fatalf("clickhouse connect failed: %v", err)
	}
	logf("Connected to ClickHouse at %s:%d as %s", cfg.chHost, cfg.chPort, cfg.chUser)

	ctx := context.Background()

	if cfg.stage == stageSchema || cfg.stage == stageBoth {
		logf("Schema stage starting")
		info, err := inspectSchema(ctx, conn, cfg)
		if err != nil {
			fatalf("schema inspection failed: %v", err)
		}

		ok, ddl, err := compareSchema(ctx, conn, cfg, info)
		if err != nil {
			fatalf("schema comparison failed: %v", err)
		}

		if ok {
			logf("Schema is already present and compatible")
		} else {
			logf("Schema is missing or incompatible. DDL:")
			fmt.Println(ddl)

			executed := false
			if cfg.executeDDL {
				executed = true
				if err := execDDL(ctx, conn, ddl); err != nil {
					fatalf("DDL execution failed: %v", err)
				}
			} else if !cfg.noPrompt {
				if confirm("Execute DDL now? [y/N] ") {
					executed = true
					if err := execDDL(ctx, conn, ddl); err != nil {
						fatalf("DDL execution failed: %v", err)
					}
				}
			}

			if !executed {
				fatalf("schema not ready; run the DDL and re-run the import")
			}
		}
		logf("Schema stage finished")
	}

	if cfg.stage == stageImport || cfg.stage == stageBoth {
		logf("Import stage starting")
		switch cfg.mode {
		case modeWide:
			logf("Preparing schema for wide import")
			info, err := inspectSchema(ctx, conn, cfg)
			if err != nil {
				fatalf("schema inspection failed: %v", err)
			}
			logf("Starting wide import")
			if err := importWide(ctx, conn, cfg, info); err != nil {
				fatalf("import failed: %v", err)
			}
		case modeJSON:
			logf("Starting json import")
			if err := importJSON(ctx, conn, cfg); err != nil {
				fatalf("import failed: %v", err)
			}
		default:
			fatalf("unknown mode: %s", cfg.mode)
		}
		logf("Import stage finished")
	}
}

func parseConfigPath() string {
	var cfgPath string
	flagSet := flag.NewFlagSet(os.Args[0], flag.ExitOnError)
	flagSet.StringVar(&cfgPath, "config", "", "path to config file")
	_ = flagSet.Parse(os.Args[1:])
	if cfgPath == "" {
		fatalf("--config is required")
	}
	return cfgPath
}

func loadConfig(path string) (config, error) {
	var raw rawConfig
	data, err := os.ReadFile(path)
	if err != nil {
		return config{}, err
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return config{}, err
	}

	cfg := config{
		filePath:    raw.FilePath,
		mode:        normalizeMode(raw.Mode),
		stage:       normalizeStage(raw.Stage),
		batchSize:   raw.BatchSize,
		chHost:      raw.CHHost,
		chPort:      raw.CHPort,
		chUser:      raw.CHUser,
		chPassword:  raw.CHPassword,
		chDatabase:  raw.CHDatabase,
		table:       raw.Table,
		timeType:    raw.TimeType,
		engine:      raw.Engine,
		partitionBy: raw.PartitionBy,
		orderBy:     raw.OrderBy,
		executeDDL:  raw.ExecuteDDL,
		noPrompt:    raw.NoPrompt,
	}

	applyDefaults(&cfg)

	if raw.ReadTimeout != "" {
		cfg.readTimeout, err = time.ParseDuration(raw.ReadTimeout)
		if err != nil {
			return config{}, fmt.Errorf("invalid read_timeout: %w", err)
		}
	}
	if cfg.filePath == "" || cfg.table == "" || cfg.chDatabase == "" {
		return config{}, errors.New("file_path, table, and ch_database are required")
	}
	if cfg.batchSize <= 0 {
		return config{}, errors.New("batch_size must be > 0")
	}
	if cfg.chPort <= 0 {
		return config{}, errors.New("ch_port must be > 0")
	}

	return cfg, nil
}

func applyDefaults(cfg *config) {
	if cfg.mode == "" {
		cfg.mode = modeWide
	}
	if cfg.stage == "" {
		cfg.stage = stageBoth
	}
	if cfg.batchSize == 0 {
		cfg.batchSize = 10000
	}
	if cfg.chHost == "" {
		cfg.chHost = "localhost"
	}
	if cfg.chPort == 0 {
		cfg.chPort = 9000
	}
	if cfg.chUser == "" {
		cfg.chUser = "default"
	}
	if cfg.timeType == "" {
		cfg.timeType = "DateTime64(9, 'UTC')"
	}
	if cfg.engine == "" {
		cfg.engine = "MergeTree"
	}
	if cfg.partitionBy == "" {
		cfg.partitionBy = "toYYYYMM(time)"
	}
	if cfg.orderBy == "" {
		cfg.orderBy = "time"
	}
	if cfg.readTimeout == 0 {
		cfg.readTimeout = 60 * time.Second
	}
}

func logf(format string, args ...interface{}) {
	ts := time.Now().UTC().Format("2006-01-02 15:04:05Z")
	fmt.Printf("[%s] %s\n", ts, fmt.Sprintf(format, args...))
}

func loadSchemaCache(path string) (schemaInfo, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return schemaInfo{}, false
	}
	var cache schemaCache
	if err := json.Unmarshal(data, &cache); err != nil {
		return schemaInfo{}, false
	}
	info := schemaInfo{
		tags:   map[string]struct{}{},
		fields: map[string]fieldType{},
	}
	for _, tag := range cache.Tags {
		info.tags[tag] = struct{}{}
	}
	for k, v := range cache.Fields {
		info.fields[k] = fieldTypeFromString(v)
	}
	return info, true
}

func saveSchemaCache(path, source string, info schemaInfo) error {
	tags := make([]string, 0, len(info.tags))
	for k := range info.tags {
		tags = append(tags, k)
	}
	sort.Strings(tags)

	fields := make(map[string]string, len(info.fields))
	for k, v := range info.fields {
		fields[k] = fieldTypeToString(v)
	}

	cache := schemaCache{
		Tags:      tags,
		Fields:    fields,
		CreatedAt: time.Now().UTC().Format(time.RFC3339),
		Source:    source,
	}

	data, err := json.MarshalIndent(cache, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0644)
}

func normalizeMode(mode string) modeType {
	mode = strings.TrimSpace(strings.ToLower(mode))
	if mode == "" {
		return ""
	}
	return modeType(mode)
}

func normalizeStage(stage string) stageType {
	stage = strings.TrimSpace(strings.ToLower(stage))
	if stage == "" {
		return ""
	}
	return stageType(stage)
}

func connectClickHouse(cfg config) (clickhouse.Conn, error) {
	addr := fmt.Sprintf("%s:%d", cfg.chHost, cfg.chPort)
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{addr},
		Auth: clickhouse.Auth{
			Database: cfg.chDatabase,
			Username: cfg.chUser,
			Password: cfg.chPassword,
		},
		Settings: clickhouse.Settings{
			"max_partitions_per_insert_block": 5000,
		},
		DialTimeout: 30 * time.Second,
		ReadTimeout: cfg.readTimeout,
		Compression: &clickhouse.Compression{Method: clickhouse.CompressionLZ4},
	})
	if err != nil {
		return nil, err
	}
	return conn, nil
}

func inspectSchema(ctx context.Context, conn clickhouse.Conn, cfg config) (schemaInfo, error) {
	if cfg.mode == modeJSON {
		return schemaInfo{}, nil
	}

	cachePath := cfg.filePath + ".schema"
	if info, ok := loadSchemaCache(cachePath); ok {
		logf("Loaded schema cache: %s", cachePath)
		return info, nil
	}

	logf("Scanning file for schema: %s", cfg.filePath)

	info := schemaInfo{
		tags:   map[string]struct{}{},
		fields: map[string]fieldType{},
	}

	f, err := os.Open(cfg.filePath)
	if err != nil {
		return info, err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 10*1024*1024)

	var totalLines int
	var skippedComments int
	var parseErrors int
	const progressEvery = 1000000
	for scanner.Scan() {
		totalLines++
		if totalLines%progressEvery == 0 {
			logf("Schema scan progress: lines=%d", totalLines)
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			skippedComments++
			continue
		}

		pl, err := parseLine(line)
		if err != nil {
			parseErrors++
			continue
		}

		for k := range pl.tags {
			info.tags[k] = struct{}{}
		}

		if pl.hasFields {
			for k, v := range pl.fields {
				info.fields[k] = promoteFieldType(info.fields[k], inferFieldType(v))
			}
		}
	}

	if err := scanner.Err(); err != nil {
		return info, err
	}

	logf("Schema scan complete: lines=%d skipped=%d parse_errors=%d tags=%d fields=%d", totalLines, skippedComments, parseErrors, len(info.tags), len(info.fields))
	if err := saveSchemaCache(cachePath, cfg.filePath, info); err != nil {
		logf("Schema cache write failed: %v", err)
	} else {
		logf("Schema cache written: %s", cachePath)
	}

	return info, nil
}

func compareSchema(ctx context.Context, conn clickhouse.Conn, cfg config, info schemaInfo) (bool, string, error) {
	expectedDDL := buildDDL(cfg, info)

	rows, err := conn.Query(ctx, "SELECT name, type FROM system.columns WHERE database = ? AND table = ?", cfg.chDatabase, cfg.table)
	if err != nil {
		return false, expectedDDL, err
	}
	defer rows.Close()

	existing := map[string]string{}
	for rows.Next() {
		var name, typ string
		if err := rows.Scan(&name, &typ); err != nil {
			return false, expectedDDL, err
		}
		existing[strings.ToLower(name)] = typ
	}

	if err := rows.Err(); err != nil {
		return false, expectedDDL, err
	}

	if len(existing) == 0 {
		return false, expectedDDL, nil
	}

	expected := buildExpectedColumns(cfg, info)
	for name, typ := range expected {
		existingType, ok := existing[strings.ToLower(name)]
		if !ok {
			return false, expectedDDL, nil
		}
		if !typeCompatible(typ, existingType) {
			return false, expectedDDL, nil
		}
	}

	return true, expectedDDL, nil
}

func buildExpectedColumns(cfg config, info schemaInfo) map[string]string {
	cols := map[string]string{}

	if cfg.mode == modeJSON {
		cols["time"] = cfg.timeType
		cols["measurement"] = "LowCardinality(String)"
		cols["tags"] = "Map(String, String)"
		cols["fields"] = "Map(String, String)"
		return cols
	}

	tagKeys := make([]string, 0, len(info.tags))
	for k := range info.tags {
		tagKeys = append(tagKeys, k)
	}
	sort.Strings(tagKeys)
	for _, k := range tagKeys {
		cols[k] = "LowCardinality(String)"
	}

	fieldKeys := make([]string, 0, len(info.fields))
	for k := range info.fields {
		fieldKeys = append(fieldKeys, k)
	}
	sort.Strings(fieldKeys)
	for _, k := range fieldKeys {
		cols[k] = fieldTypeToCH(info.fields[k])
	}

	cols["time"] = cfg.timeType
	return cols
}

func buildDDL(cfg config, info schemaInfo) string {
	cols := buildExpectedColumns(cfg, info)

	keys := make([]string, 0, len(cols))
	for k := range cols {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	colLines := make([]string, 0, len(keys))
	for _, k := range keys {
		colLines = append(colLines, fmt.Sprintf("`%s` %s", k, cols[k]))
	}

	return fmt.Sprintf("CREATE TABLE `%s` (\n    %s\n) ENGINE = %s\nPARTITION BY %s\nORDER BY (%s);", cfg.table, strings.Join(colLines, ",\n    "), cfg.engine, cfg.partitionBy, cfg.orderBy)
}

func execDDL(ctx context.Context, conn clickhouse.Conn, ddl string) error {
	return conn.Exec(ctx, ddl)
}

func importWide(ctx context.Context, conn clickhouse.Conn, cfg config, info schemaInfo) error {
	cols := buildExpectedColumns(cfg, info)
	colOrder := make([]string, 0, len(cols))
	for k := range cols {
		colOrder = append(colOrder, k)
	}
	sort.Strings(colOrder)

	defaults := buildDefaultValues(cols)

	query := fmt.Sprintf("INSERT INTO `%s` (%s)", cfg.table, backtickJoin(colOrder))
	batch, err := conn.PrepareBatch(ctx, query)
	if err != nil {
		return err
	}

	f, err := os.Open(cfg.filePath)
	if err != nil {
		return err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 10*1024*1024)

	count := 0
	var totalLines int
	var skippedComments int
	var parseErrors int
	var missingTime int
	logf("Importing in wide mode: file=%s batch_size=%d", cfg.filePath, cfg.batchSize)
	for scanner.Scan() {
		totalLines++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			skippedComments++
			continue
		}

		pl, err := parseLine(line)
		if err != nil {
			parseErrors++
			continue
		}
		if !pl.hasTime {
			missingTime++
			continue
		}

		row := make([]interface{}, 0, len(colOrder))
		for _, col := range colOrder {
			if col == "time" {
				row = append(row, time.Unix(0, pl.timestamp).UTC())
				continue
			}

			if v, ok := pl.tags[col]; ok {
				row = append(row, v)
				continue
			}

			if v, ok := pl.fields[col]; ok {
				row = append(row, normalizeFieldValue(v))
				continue
			}

			row = append(row, defaults[col])
		}

		if err := batch.Append(row...); err != nil {
			return err
		}
		count++

		if count%cfg.batchSize == 0 {
			if err := batch.Send(); err != nil {
				return err
			}
			batch, err = conn.PrepareBatch(ctx, query)
			if err != nil {
				return err
			}
			fmt.Printf("Inserted %d rows...\n", count)
		}
	}

	if err := scanner.Err(); err != nil {
		return err
	}

	if err := batch.Send(); err != nil {
		return err
	}

	logf("Import complete: inserted=%d lines=%d skipped=%d parse_errors=%d missing_time=%d", count, totalLines, skippedComments, parseErrors, missingTime)
	return nil
}

func importJSON(ctx context.Context, conn clickhouse.Conn, cfg config) error {
	query := fmt.Sprintf("INSERT INTO `%s` (`time`, `measurement`, `tags`, `fields`)", cfg.table)
	batch, err := conn.PrepareBatch(ctx, query)
	if err != nil {
		return err
	}

	f, err := os.Open(cfg.filePath)
	if err != nil {
		return err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 10*1024*1024)

	count := 0
	var totalLines int
	var skippedComments int
	var parseErrors int
	var missingTime int
	logf("Importing in json mode: file=%s batch_size=%d", cfg.filePath, cfg.batchSize)
	for scanner.Scan() {
		totalLines++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			skippedComments++
			continue
		}

		pl, err := parseLine(line)
		if err != nil {
			parseErrors++
			continue
		}
		if !pl.hasTime {
			missingTime++
			continue
		}

		fieldMap := map[string]string{}
		for k, v := range pl.fields {
			fieldMap[k] = fmt.Sprintf("%v", v)
		}

		if err := batch.Append(time.Unix(0, pl.timestamp).UTC(), pl.measurement, pl.tags, fieldMap); err != nil {
			return err
		}
		count++

		if count%cfg.batchSize == 0 {
			if err := batch.Send(); err != nil {
				return err
			}
			batch, err = conn.PrepareBatch(ctx, query)
			if err != nil {
				return err
			}
			fmt.Printf("Inserted %d rows...\n", count)
		}
	}

	if err := scanner.Err(); err != nil {
		return err
	}

	if err := batch.Send(); err != nil {
		return err
	}

	logf("Import complete: inserted=%d lines=%d skipped=%d parse_errors=%d missing_time=%d", count, totalLines, skippedComments, parseErrors, missingTime)
	return nil
}

func parseLine(line string) (parsedLine, error) {
	var pl parsedLine

	line = strings.TrimSpace(line)
	if line == "" {
		return pl, errors.New("empty line")
	}

	firstSpace := findFirstUnescapedSpace(line)
	if firstSpace == -1 {
		measurement, tags, err := parseMeasurementAndTags(line)
		if err != nil {
			return pl, err
		}
		pl.measurement = measurement
		pl.tags = tags
		pl.fields = map[string]interface{}{}
		pl.hasFields = false
		pl.hasTime = false
		return pl, nil
	}

	measurementPart := line[:firstSpace]
	rest := strings.TrimSpace(line[firstSpace+1:])
	if rest == "" {
		return pl, errors.New("missing field set")
	}

	fieldPart, tsPart := splitFieldsAndTimestamp(rest)

	measurement, tags, err := parseMeasurementAndTags(measurementPart)
	if err != nil {
		return pl, err
	}

	pl.measurement = measurement
	pl.tags = tags

	fields, err := parseFields(fieldPart)
	if err != nil {
		return pl, err
	}

	pl.fields = fields
	pl.hasFields = len(fields) > 0

	if tsPart != "" {
		ts, err := strconv.ParseInt(tsPart, 10, 64)
		if err == nil {
			pl.timestamp = ts
			pl.hasTime = true
		}
	}

	return pl, nil
}

func parseMeasurementAndTags(part string) (string, map[string]string, error) {
	pieces := splitWithEscapes(part, ',', false)
	if len(pieces) == 0 {
		return "", nil, errors.New("invalid measurement")
	}

	measurement := unescapeKey(pieces[0])
	tags := map[string]string{}

	for _, p := range pieces[1:] {
		if p == "" {
			continue
		}
		k, v, ok := splitKV(p)
		if !ok {
			continue
		}
		tags[unescapeKey(k)] = unescapeKey(v)
	}

	return measurement, tags, nil
}

func parseFields(part string) (map[string]interface{}, error) {
	fields := map[string]interface{}{}
	if part == "" {
		return fields, nil
	}

	pieces := splitWithEscapes(part, ',', true)
	for _, p := range pieces {
		if p == "" {
			continue
		}
		k, v, ok := splitKV(p)
		if !ok {
			continue
		}

		key := unescapeKey(k)
		value, err := parseFieldValue(v)
		if err != nil {
			continue
		}
		fields[key] = value
	}

	return fields, nil
}

func parseFieldValue(raw string) (interface{}, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, errors.New("empty field value")
	}

	if strings.HasPrefix(raw, "\"") && strings.HasSuffix(raw, "\"") && len(raw) >= 2 {
		return unescapeQuoted(raw[1 : len(raw)-1]), nil
	}

	if raw == "true" || raw == "t" || raw == "T" {
		return uint8(1), nil
	}
	if raw == "false" || raw == "f" || raw == "F" {
		return uint8(0), nil
	}

	if strings.HasSuffix(raw, "i") {
		v, err := strconv.ParseInt(strings.TrimSuffix(raw, "i"), 10, 64)
		if err != nil {
			return nil, err
		}
		return v, nil
	}

	if strings.HasPrefix(raw, "0x") || strings.HasPrefix(raw, "0X") {
		v, err := strconv.ParseInt(raw[2:], 16, 64)
		if err == nil {
			return v, nil
		}
	}

	v, err := strconv.ParseFloat(raw, 64)
	if err == nil {
		return v, nil
	}

	return raw, nil
}

func splitKV(part string) (string, string, bool) {
	idx := findFirstUnescapedEquals(part)
	if idx == -1 {
		return "", "", false
	}
	return part[:idx], part[idx+1:], true
}

func findFirstUnescapedSpace(s string) int {
	for i := 0; i < len(s); i++ {
		if s[i] == ' ' && !isEscaped(s, i) {
			return i
		}
	}
	return -1
}

func splitFieldsAndTimestamp(rest string) (string, string) {
	inQuote := false
	for i := len(rest) - 1; i >= 0; i-- {
		if rest[i] == '"' && !isEscaped(rest, i) {
			inQuote = !inQuote
		}
		if rest[i] == ' ' && !isEscaped(rest, i) && !inQuote {
			return strings.TrimSpace(rest[:i]), strings.TrimSpace(rest[i+1:])
		}
	}
	return rest, ""
}

func findFirstUnescapedEquals(s string) int {
	for i := 0; i < len(s); i++ {
		if s[i] == '=' && !isEscaped(s, i) {
			return i
		}
	}
	return -1
}

func splitWithEscapes(s string, sep rune, allowQuotes bool) []string {
	parts := []string{}
	start := 0
	inQuote := false
	for i := 0; i < len(s); i++ {
		if allowQuotes && s[i] == '"' && !isEscaped(s, i) {
			inQuote = !inQuote
		}
		if rune(s[i]) == sep && !isEscaped(s, i) && !inQuote {
			parts = append(parts, s[start:i])
			start = i + 1
		}
	}
	parts = append(parts, s[start:])
	return parts
}

func isEscaped(s string, idx int) bool {
	if idx == 0 {
		return false
	}
	count := 0
	for i := idx - 1; i >= 0 && s[i] == '\\'; i-- {
		count++
	}
	return count%2 == 1
}

func unescapeKey(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			b.WriteByte(s[i+1])
			i++
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func unescapeQuoted(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			b.WriteByte(s[i+1])
			i++
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func inferFieldType(v interface{}) fieldType {
	switch v.(type) {
	case int64:
		return fieldInt
	case float64:
		return fieldFloat
	case uint8:
		return fieldBool
	case string:
		return fieldString
	default:
		return fieldString
	}
}

func promoteFieldType(existing, incoming fieldType) fieldType {
	if existing == fieldUnknown {
		return incoming
	}
	if existing == incoming {
		return existing
	}
	if existing == fieldString || incoming == fieldString {
		return fieldString
	}
	if (existing == fieldFloat && incoming == fieldInt) || (existing == fieldInt && incoming == fieldFloat) {
		return fieldFloat
	}
	if (existing == fieldBool && incoming == fieldInt) || (existing == fieldInt && incoming == fieldBool) {
		return fieldString
	}
	if (existing == fieldBool && incoming == fieldFloat) || (existing == fieldFloat && incoming == fieldBool) {
		return fieldString
	}
	return fieldString
}

func fieldTypeToCH(ft fieldType) string {
	switch ft {
	case fieldInt:
		return "Int64"
	case fieldFloat:
		return "Float64"
	case fieldBool:
		return "UInt8"
	case fieldString:
		return "String"
	default:
		return "String"
	}
}

func fieldTypeToString(ft fieldType) string {
	switch ft {
	case fieldInt:
		return "int"
	case fieldFloat:
		return "float"
	case fieldBool:
		return "bool"
	case fieldString:
		return "string"
	default:
		return "string"
	}
}

func fieldTypeFromString(s string) fieldType {
	s = strings.TrimSpace(strings.ToLower(s))
	switch s {
	case "int":
		return fieldInt
	case "float":
		return fieldFloat
	case "bool":
		return fieldBool
	case "string":
		return fieldString
	default:
		return fieldString
	}
}

func normalizeFieldValue(v interface{}) interface{} {
	switch val := v.(type) {
	case int64:
		return val
	case float64:
		return val
	case uint8:
		return val
	case string:
		return val
	default:
		return fmt.Sprintf("%v", v)
	}
}

func buildDefaultValues(cols map[string]string) map[string]interface{} {
	defaults := map[string]interface{}{}
	for col, typ := range cols {
		if col == "time" {
			continue
		}
		t := strings.ToLower(typ)
		switch {
		case strings.Contains(t, "string"):
			defaults[col] = ""
		case strings.Contains(t, "int"):
			defaults[col] = int64(0)
		case strings.Contains(t, "float"):
			defaults[col] = float64(0)
		case strings.Contains(t, "uint"):
			defaults[col] = uint8(0)
		default:
			defaults[col] = ""
		}
	}
	return defaults
}

func backtickJoin(cols []string) string {
	b := strings.Builder{}
	for i, c := range cols {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString("`")
		b.WriteString(c)
		b.WriteString("`")
	}
	return b.String()
}

func typeCompatible(expected, actual string) bool {
	e := normalizeType(expected)
	a := normalizeType(actual)
	if e == a {
		return true
	}

	if e == "lowcardinality(string)" && a == "string" {
		return true
	}
	if e == "string" && a == "lowcardinality(string)" {
		return true
	}
	if e == "float64" && a == "float32" {
		return true
	}
	if e == "uint8" && a == "bool" {
		return true
	}
	if e == "bool" && a == "uint8" {
		return true
	}
	return false
}

func normalizeType(t string) string {
	t = strings.ToLower(t)
	t = strings.ReplaceAll(t, " ", "")
	return t
}

func confirm(prompt string) bool {
	fmt.Print(prompt)
	reader := bufio.NewReader(os.Stdin)
	line, _ := reader.ReadString('\n')
	line = strings.TrimSpace(strings.ToLower(line))
	return line == "y" || line == "yes"
}

func fatalf(format string, args ...interface{}) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}

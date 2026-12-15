package surrealdb

/*
#cgo !surrealdb_release LDFLAGS: -L${SRCDIR}/native/target/debug
#cgo surrealdb_release LDFLAGS: -L${SRCDIR}/native/target/release
#cgo LDFLAGS: -lselvedge_surreal
#cgo darwin LDFLAGS: -framework IOKit -framework Security -framework CoreFoundation -framework SystemConfiguration -lc++
#cgo linux LDFLAGS: -ldl -lm -lpthread -lstdc++
#include <stdlib.h>
static inline void free_input(char *p) { free(p); }
typedef struct Engine Engine;
char *sv_open(const char*, Engine**);
typedef struct Values Values;
typedef struct { Values *values; size_t len; } Rows;
typedef struct { const unsigned char *data; size_t len; } Row;
Row sv_row(const Values*, size_t);
void sv_drop_rows(Values*);
char *sv_query(const Engine*, const char*, const char*, Rows*);
char *sv_close(Engine*);
void sv_free(char*);
typedef struct { Engine *handle; Rows rows; char *error; } NativeResult;
static inline NativeResult open_database(const char *path) {
    NativeResult result = {0};
    result.error = sv_open(path, &result.handle);
    return result;
}
static inline NativeResult query_database(Engine *db, const char *sql, const char *args, int read) {
    NativeResult result = {0};
    result.error = sv_query(db, sql, args, read ? &result.rows : NULL);
    return result;
}
*/
import "C"

import (
	"encoding/json"
	"errors"
)

type engine struct{ ptr *C.Engine }

func nativeError(p *C.char) error {
	if p == nil {
		return nil
	}
	defer C.sv_free(p)
	return errors.New("SurrealDB: " + C.GoString(p))
}

func (e *engine) open(path string) error {
	p := C.CString(path)
	defer C.free_input(p)
	result := C.open_database(p)
	e.ptr = result.handle
	return nativeError(result.error)
}

type nativeRows struct{ raw C.Rows }

func (r nativeRows) close() { C.sv_drop_rows(r.raw.values) }

func (r nativeRows) size() int { return int(r.raw.len) }

func (r nativeRows) at(i int) (data *byte, size int) {
	row := C.sv_row(r.raw.values, C.size_t(i))
	return (*byte)(row.data), int(row.len)
}

func (e *engine) query(sql string, args any, read bool) (nativeRows, error) {
	data, err := json.Marshal(args)
	if err != nil {
		return nativeRows{}, err
	}
	q := C.CString(sql)
	defer C.free_input(q)
	p := C.CString(string(data))
	defer C.free_input(p)
	var wantRows C.int
	if read {
		wantRows = 1
	}
	result := C.query_database(e.ptr, q, p, wantRows)
	return nativeRows{raw: result.rows}, nativeError(result.error)
}

const commitSQL = `BEGIN TRANSACTION;
FOR $op IN $args {
 IF $op.remove {
  DELETE type::record($op.tbl, $op.rid);
 } ELSE {
  UPSERT type::record($op.tbl, $op.rid) CONTENT $op.fields;
 };
};
COMMIT TRANSACTION;`

func (e *engine) close() error { return nativeError(C.sv_close(e.ptr)) }

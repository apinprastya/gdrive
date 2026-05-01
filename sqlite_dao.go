package gdrive

import (
	"context"
	"database/sql"
	"time"

	_ "modernc.org/sqlite"
)

const schema = `
CREATE TABLE IF NOT EXISTS file_info (
	file_id     TEXT    NOT NULL,
	filepath    TEXT    NOT NULL PRIMARY KEY,
	last_access INTEGER NOT NULL,
	size        INTEGER NOT NULL,
	mime_type   TEXT    NOT NULL
);
`

// SQLiteDao is a Dao implementation backed by a SQLite database.
type SQLiteDao struct {
	db *sql.DB
}

// NewSQLiteDao opens (or creates) the SQLite database at the given path and
// applies the schema. Close the returned dao when done to release the file.
func NewSQLiteDao(dbPath string) (*SQLiteDao, error) {
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, err
	}
	if _, err = db.Exec(schema); err != nil {
		db.Close()
		return nil, err
	}
	return &SQLiteDao{db: db}, nil
}

// Close releases the underlying database connection.
func (s *SQLiteDao) Close() error {
	return s.db.Close()
}

func (s *SQLiteDao) InsertOrUpdate(ctx context.Context, fileInfo *FileInfo) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO file_info (file_id, filepath, last_access, size, mime_type)
		 VALUES (?, ?, ?, ?, ?)
		 ON CONFLICT(filepath) DO UPDATE SET
		   file_id     = excluded.file_id,
		   last_access = excluded.last_access,
		   size        = excluded.size,
		   mime_type   = excluded.mime_type`,
		fileInfo.FileID,
		fileInfo.Filepath,
		fileInfo.LastAccess.UnixMilli(),
		fileInfo.Size,
		fileInfo.MimeType,
	)
	return err
}

func (s *SQLiteDao) Touch(ctx context.Context, filepathName string, date time.Time) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE file_info SET last_access = ? WHERE filepath = ?`,
		date.UnixMilli(), filepathName,
	)
	return err
}

func (s *SQLiteDao) Delete(ctx context.Context, filepathName string) error {
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM file_info WHERE filepath = ?`,
		filepathName,
	)
	return err
}

func (s *SQLiteDao) TotalSize(ctx context.Context) (int64, error) {
	var total int64
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(SUM(size), 0) FROM file_info`).Scan(&total)
	return total, err
}

func (s *SQLiteDao) QueryOldest(ctx context.Context, limit int) ([]FileInfo, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT file_id, filepath, last_access, size, mime_type
		 FROM file_info
		 ORDER BY last_access ASC
		 LIMIT ?`,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []FileInfo
	for rows.Next() {
		var fi FileInfo
		var lastAccessMS int64
		if err := rows.Scan(&fi.FileID, &fi.Filepath, &lastAccessMS, &fi.Size, &fi.MimeType); err != nil {
			return nil, err
		}
		fi.LastAccess = time.UnixMilli(lastAccessMS)
		result = append(result, fi)
	}
	return result, rows.Err()
}

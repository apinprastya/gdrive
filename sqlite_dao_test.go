package gdrive

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newTestSQLiteDao(t *testing.T) *SQLiteDao {
	t.Helper()
	f, err := os.CreateTemp("", "gdrive-sqlite-test-*.db")
	require.NoError(t, err)
	f.Close()
	t.Cleanup(func() { os.Remove(f.Name()) })

	dao, err := NewSQLiteDao(f.Name())
	require.NoError(t, err)
	t.Cleanup(func() { dao.Close() })
	return dao
}

func TestSQLiteDao_InsertAndTotalSize(t *testing.T) {
	dao := newTestSQLiteDao(t)
	ctx := context.Background()

	total, err := dao.TotalSize(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(0), total)

	err = dao.InsertOrUpdate(ctx, &FileInfo{
		FileID:     "id1",
		Filepath:   "a/b.txt",
		LastAccess: time.Now(),
		Size:       100,
		MimeType:   "text/plain",
	})
	require.NoError(t, err)

	err = dao.InsertOrUpdate(ctx, &FileInfo{
		FileID:     "id2",
		Filepath:   "a/c.txt",
		LastAccess: time.Now(),
		Size:       200,
		MimeType:   "text/plain",
	})
	require.NoError(t, err)

	total, err = dao.TotalSize(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(300), total)
}

func TestSQLiteDao_InsertOrUpdate_UpdatesExisting(t *testing.T) {
	dao := newTestSQLiteDao(t)
	ctx := context.Background()

	err := dao.InsertOrUpdate(ctx, &FileInfo{
		FileID: "id1", Filepath: "f.txt", Size: 50, MimeType: "text/plain", LastAccess: time.Now(),
	})
	require.NoError(t, err)

	err = dao.InsertOrUpdate(ctx, &FileInfo{
		FileID: "id1-new", Filepath: "f.txt", Size: 999, MimeType: "application/pdf", LastAccess: time.Now(),
	})
	require.NoError(t, err)

	total, err := dao.TotalSize(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(999), total)
}

func TestSQLiteDao_Touch(t *testing.T) {
	dao := newTestSQLiteDao(t)
	ctx := context.Background()

	old := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	err := dao.InsertOrUpdate(ctx, &FileInfo{
		FileID: "id1", Filepath: "f.txt", Size: 10, MimeType: "text/plain", LastAccess: old,
	})
	require.NoError(t, err)

	newTime := time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC)
	err = dao.Touch(ctx, "f.txt", newTime)
	require.NoError(t, err)

	results, err := dao.QueryOldest(ctx, 1)
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Equal(t, newTime.UnixMilli(), results[0].LastAccess.UnixMilli())
}

func TestSQLiteDao_Delete(t *testing.T) {
	dao := newTestSQLiteDao(t)
	ctx := context.Background()

	err := dao.InsertOrUpdate(ctx, &FileInfo{
		FileID: "id1", Filepath: "f.txt", Size: 10, MimeType: "text/plain", LastAccess: time.Now(),
	})
	require.NoError(t, err)

	err = dao.Delete(ctx, "f.txt")
	require.NoError(t, err)

	total, err := dao.TotalSize(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(0), total)
}

func TestSQLiteDao_QueryOldest(t *testing.T) {
	dao := newTestSQLiteDao(t)
	ctx := context.Background()

	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	files := []FileInfo{
		{FileID: "a", Filepath: "a.txt", Size: 10, MimeType: "text/plain", LastAccess: base.Add(3 * time.Hour)},
		{FileID: "b", Filepath: "b.txt", Size: 20, MimeType: "text/plain", LastAccess: base.Add(1 * time.Hour)},
		{FileID: "c", Filepath: "c.txt", Size: 30, MimeType: "text/plain", LastAccess: base.Add(2 * time.Hour)},
	}
	for i := range files {
		require.NoError(t, dao.InsertOrUpdate(ctx, &files[i]))
	}

	results, err := dao.QueryOldest(ctx, 2)
	require.NoError(t, err)
	require.Len(t, results, 2)
	require.Equal(t, "b.txt", results[0].Filepath)
	require.Equal(t, "c.txt", results[1].Filepath)
}

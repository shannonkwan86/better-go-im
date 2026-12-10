package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/go-sql-driver/mysql"
)

const mysqlErrDupEntry uint16 = 1062

// MySQLStore 基于 Go 标准库 database/sql 实现 MessageStore。
type MySQLStore struct {
	db *sql.DB
}

var _ MessageStore = (*MySQLStore)(nil)

// NewMySQLStore 初始化 MySQL 连接池并执行一次探活，确保启动阶段快速暴露配置或网络问题。
func NewMySQLStore(ctx context.Context, dsn string) (*MySQLStore, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}

	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(10)
	db.SetConnMaxLifetime(5 * time.Minute)

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping mysql: %w", err)
	}

	return &MySQLStore{db: db}, nil
}

// Close 关闭底层数据库连接池，释放连接与后台协程。
func (s *MySQLStore) Close() error {
	return s.db.Close()
}

// SaveMessage 幂等写入消息：首次成功返回 (seq, false, nil)；命中 1062 唯一键冲突时查回原 seq 并返回 (seq, true, nil)。
func (s *MySQLStore) SaveMessage(ctx context.Context, msg Message) (int64, bool, error) {
	const insertSQL = `INSERT INTO messages (msg_id, from_user, to_user, content) VALUES (?, ?, ?, ?)`
	res, err := s.db.ExecContext(ctx, insertSQL, msg.MsgID, msg.From, msg.To, msg.Content)
	if err == nil {
		seq, idErr := res.LastInsertId()
		if idErr != nil {
			return 0, false, fmt.Errorf("read last insert id: %w", idErr)
		}
		return seq, false, nil
	}

	var mysqlErr *mysql.MySQLError
	if !errors.As(err, &mysqlErr) || mysqlErr.Number != mysqlErrDupEntry {
		return 0, false, fmt.Errorf("insert message: %w", err)
	}

	const selectSeqSQL = `SELECT id FROM messages WHERE msg_id = ?`
	var seq int64
	if qErr := s.db.QueryRowContext(ctx, selectSeqSQL, msg.MsgID).Scan(&seq); qErr != nil {
		return 0, false, fmt.Errorf("query existing seq for msg_id=%s: %w", msg.MsgID, qErr)
	}
	return seq, true, nil
}

// ListOfflineMessages 基于联合索引 (to_user, id) 按游标升序拉取离线消息。
func (s *MySQLStore) ListOfflineMessages(ctx context.Context, toUser string, afterSeq int64, limit int) ([]Message, error) {
	const querySQL = `
		SELECT id, msg_id, from_user, to_user, content, created_at
		FROM messages
		WHERE to_user = ? AND id > ?
		ORDER BY id ASC
		LIMIT ?`

	rows, err := s.db.QueryContext(ctx, querySQL, toUser, afterSeq, limit)
	if err != nil {
		return nil, fmt.Errorf("query offline messages: %w", err)
	}
	defer rows.Close()

	msgs := make([]Message, 0, limit)
	for rows.Next() {
		var m Message
		if err := rows.Scan(&m.Seq, &m.MsgID, &m.From, &m.To, &m.Content, &m.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan message: %w", err)
		}
		msgs = append(msgs, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate messages: %w", err)
	}
	return msgs, nil
}

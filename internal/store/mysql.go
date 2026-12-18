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

// SaveMessage 在同一事务内推进版本并写入消息，提交前始终持有收件人版本行锁。
func (s *MySQLStore) SaveMessage(ctx context.Context, msg Message) (SavedMessage, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return SavedMessage{}, false, fmt.Errorf("begin save: %w", err)
	}
	defer tx.Rollback() // 兜底。正常路径显式提交或回滚。

	seq, err := nextInboxSeq(ctx, tx, msg.To)
	if err != nil {
		return SavedMessage{}, false, errors.Join(err, tx.Rollback())
	}

	const insert = `INSERT INTO messages (msg_id, from_user, to_user, inbox_seq, content)
		VALUES (?, ?, ?, ?, ?)`
	_, err = tx.ExecContext(ctx, insert, msg.MsgID, msg.From, msg.To, seq, msg.Content)
	if err != nil {
		// 1062 只撤销失败的 INSERT。先撤销发号、释放连接，再从主库查重。
		if rollbackErr := tx.Rollback(); rollbackErr != nil {
			return SavedMessage{}, false, fmt.Errorf("save: %w; rollback: %w", err, rollbackErr)
		}
		var duplicate *mysql.MySQLError
		if !errors.As(err, &duplicate) || duplicate.Number != mysqlErrDupEntry {
			return SavedMessage{}, false, fmt.Errorf("save message: %w", err)
		}
		return s.lookupDuplicate(ctx, msg, err)
	}

	if err := tx.Commit(); err != nil {
		return SavedMessage{}, false, fmt.Errorf("commit message (outcome unknown): %w", err)
	}
	return SavedMessage{Seq: seq, To: msg.To, Content: msg.Content}, false, nil
}

// nextInboxSeq 首次从 1 开始，后续递增。事务可读到自己刚写入的值。
func nextInboxSeq(ctx context.Context, tx *sql.Tx, to string) (int64, error) {
	const advance = `INSERT INTO user_sequences (user_id, current_seq) VALUES (?, 1)
		ON DUPLICATE KEY UPDATE current_seq = current_seq + 1`
	if _, err := tx.ExecContext(ctx, advance, to); err != nil {
		return 0, fmt.Errorf("advance inbox version: %w", err)
	}
	var seq int64
	const read = `SELECT current_seq FROM user_sequences WHERE user_id = ?`
	if err := tx.QueryRowContext(ctx, read, to).Scan(&seq); err != nil {
		return 0, fmt.Errorf("read inbox version: %w", err)
	}
	return seq, nil
}

func (s *MySQLStore) lookupDuplicate(ctx context.Context, msg Message, cause error) (SavedMessage, bool, error) {
	const query = `SELECT inbox_seq, to_user, content FROM messages WHERE from_user = ? AND msg_id = ?`
	var saved SavedMessage
	err := s.db.QueryRowContext(ctx, query, msg.From, msg.MsgID).Scan(&saved.Seq, &saved.To, &saved.Content)
	if errors.Is(err, sql.ErrNoRows) {
		return SavedMessage{}, false, fmt.Errorf("unique conflict without matching sender message: %w", cause)
	}
	if err != nil {
		return SavedMessage{}, false, fmt.Errorf("read original message: %w", err)
	}
	return saved, true, nil
}

// ListOfflineMessages 基于联合索引 (to_user, inbox_seq) 按游标升序拉取离线消息。
func (s *MySQLStore) ListOfflineMessages(ctx context.Context, toUser string, afterSeq int64, limit int) ([]Message, error) {
	const querySQL = `
		SELECT inbox_seq, msg_id, from_user, to_user, content, created_at
		FROM messages
		WHERE to_user = ? AND inbox_seq > ?
		ORDER BY inbox_seq ASC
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

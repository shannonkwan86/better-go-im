-- MySQL 8.0.17+，一次性升级。空库先执行 001，存量库先停写并备份。
-- 用 mysql 批处理执行，遇错即停（禁止 --force）。DDL 隐式提交，失败后按备份恢复。
-- 仅在新版 Store 就绪后切换业务，客户端从 after_seq=0 重新同步。

-- 临时表的 CHECK 在首次持久化 DDL 前阻止异常数据。失败时检查报错中的约束名。
CREATE TEMPORARY TABLE m31_checks (
    valid_ids BOOLEAN NOT NULL CONSTRAINT chk_m31_nonblank_ids CHECK (valid_ids = 1),
    distinct_users BOOLEAN NOT NULL CONSTRAINT chk_m31_unambiguous_users CHECK (distinct_users = 1)
);

INSERT INTO m31_checks (valid_ids, distinct_users)
SELECT NOT EXISTS (
    SELECT 1 FROM messages
    WHERE REGEXP_LIKE(msg_id, '^$|^[[:space:]]|[[:space:]]$')
       OR REGEXP_LIKE(from_user, '^$|^[[:space:]]|[[:space:]]$')
       OR REGEXP_LIKE(to_user, '^$|^[[:space:]]|[[:space:]]$')
), NOT EXISTS (
    -- 旧排序规则下相等、按新规则不同的身份需人工确认，收发两端一起检查。
    SELECT 1 FROM (
        SELECT from_user AS uid FROM messages
        UNION ALL
        SELECT to_user FROM messages
    ) AS users
    GROUP BY uid COLLATE utf8mb4_unicode_ci
    HAVING COUNT(DISTINCT uid COLLATE utf8mb4_0900_bin) > 1
);
DROP TEMPORARY TABLE m31_checks;

CREATE TABLE user_sequences (
    user_id VARCHAR(64) NOT NULL PRIMARY KEY,
    current_seq BIGINT NOT NULL CHECK (current_seq > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- 先允许 NULL 作为过渡状态，保留物理主键和正文排序规则。
ALTER TABLE messages
    MODIFY msg_id VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
    MODIFY from_user VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
    MODIFY to_user VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
    ADD COLUMN inbox_seq BIGINT NULL;

START TRANSACTION;
UPDATE messages AS m
JOIN (
    SELECT id, ROW_NUMBER() OVER (PARTITION BY to_user ORDER BY id) AS seq
    FROM messages
) AS numbered ON numbered.id = m.id
SET m.inbox_seq = numbered.seq;

INSERT INTO user_sequences (user_id, current_seq)
SELECT to_user, MAX(inbox_seq) FROM messages GROUP BY to_user;
COMMIT;

ALTER TABLE messages
    MODIFY inbox_seq BIGINT NOT NULL,
    ADD CONSTRAINT chk_inbox_seq_positive CHECK (inbox_seq > 0),
    ADD UNIQUE KEY uk_sender_msg (from_user, msg_id),
    ADD UNIQUE KEY uk_inbox_seq (to_user, inbox_seq),
    DROP INDEX uk_msg_id,
    DROP INDEX idx_to_id;

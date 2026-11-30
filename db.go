package main

import (
	"time"

	"github.com/glebarez/sqlite"
	"github.com/shopspring/decimal"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

var DB *gorm.DB

// Transfer 交易记录，字段参照 bepusdt 的 transfer 结构
type Transfer struct {
	ID          int64           `gorm:"primaryKey"`
	Network     string          `gorm:"index;not null"`
	TradeType   string          `gorm:"index;not null"`
	TxHash      string          `gorm:"uniqueIndex:idx_tx_log;not null"`
	LogIndex    int64           `gorm:"uniqueIndex:idx_tx_log;not null"` // 原生币交易为 -1
	FromAddress string          `gorm:"index;not null"`
	RecvAddress string          `gorm:"index;not null"`
	Amount      decimal.Decimal `gorm:"type:text;not null"`
	BlockNum    int64           `gorm:"index;not null"`
	Timestamp   time.Time       `gorm:"not null"`
	Direction   string          `gorm:"not null"` // 收入 / 支出
	Notified    bool            `gorm:"index;default:false"`
	NotifyTry   int             `gorm:"default:0"`
	Fraud       string          // 交易对手被标记为欺诈地址的原因（非空则不通知）
	FraudTry    int             `gorm:"default:0"`
	CreatedAt   time.Time
}

// TxLink 地址-交易金额-区块-交易哈希-完整带有交易哈希的查询链接
type TxLink struct {
	ID         int64  `gorm:"primaryKey"`
	TransferID int64  `gorm:"uniqueIndex;not null"`
	Address    string `gorm:"index;not null"` // 被监控地址
	Amount     string `gorm:"not null"`
	BlockNum   int64  `gorm:"not null"`
	TxHash     string `gorm:"index;not null"`
	URL        string `gorm:"not null"`
	CreatedAt  time.Time
}

// ScanProgress 各网络已扫描到的区块高度
type ScanProgress struct {
	Network   string `gorm:"primaryKey"`
	BlockNum  int64
	UpdatedAt time.Time
}

func InitDB(path string) error {
	var err error
	DB, err = gorm.Open(sqlite.Open(path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		return err
	}
	return DB.AutoMigrate(&Transfer{}, &TxLink{}, &ScanProgress{}, &AddressLabel{})
}

// SaveTransfer 写入交易，已存在则返回 false
func SaveTransfer(t *Transfer, watched string) (bool, error) {
	created := false
	err := DB.Transaction(func(tx *gorm.DB) error {
		res := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(t)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return nil
		}
		created = true
		return tx.Create(&TxLink{
			TransferID: t.ID,
			Address:    watched,
			Amount:     t.Amount.String(),
			BlockNum:   t.BlockNum,
			TxHash:     t.TxHash,
			URL:        TxURL(t.Network, t.TxHash),
		}).Error
	})
	return created, err
}

func GetProgress(network string) int64 {
	var p ScanProgress
	if DB.Where("network = ?", network).First(&p).Error != nil {
		return 0
	}
	return p.BlockNum
}

func SetProgress(network string, num int64) {
	DB.Clauses(clause.OnConflict{UpdateAll: true}).Create(&ScanProgress{Network: network, BlockNum: num, UpdatedAt: time.Now()})
}

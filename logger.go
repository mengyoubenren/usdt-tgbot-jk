package main

import (
	"io"
	"os"
	"path/filepath"

	"github.com/natefinch/lumberjack"
	"github.com/sirupsen/logrus"
)

// 日志按级别分文件写入：log-TRACE.log、log-debug.log、log-info.log、log-warn.log、log-error.log
// 控制台仅输出 info 及以上级别

var Log *logrus.Logger

type levelFileHook struct {
	writers   map[logrus.Level]io.Writer
	formatter logrus.Formatter
}

func (h *levelFileHook) Levels() []logrus.Level { return logrus.AllLevels }

func (h *levelFileHook) Fire(e *logrus.Entry) error {
	w, ok := h.writers[e.Level]
	if !ok {
		w = h.writers[logrus.ErrorLevel] // fatal / panic 写入 error 文件
	}
	b, err := h.formatter.Format(e)
	if err != nil {
		return err
	}
	_, err = w.Write(b)
	return err
}

type consoleHook struct{ formatter logrus.Formatter }

func (h *consoleHook) Levels() []logrus.Level {
	return []logrus.Level{logrus.PanicLevel, logrus.FatalLevel, logrus.ErrorLevel, logrus.WarnLevel, logrus.InfoLevel}
}

func (h *consoleHook) Fire(e *logrus.Entry) error {
	b, err := h.formatter.Format(e)
	if err != nil {
		return err
	}
	_, err = os.Stdout.Write(b)
	return err
}

func InitLogger(dir string) error {
	if err := os.MkdirAll(dir, os.ModePerm); err != nil {
		return err
	}

	newFile := func(name string) io.Writer {
		return &lumberjack.Logger{
			Filename:   filepath.Join(dir, name),
			MaxSize:    100,
			MaxBackups: 5,
			MaxAge:     7,
			Compress:   true,
		}
	}

	Log = logrus.New()
	Log.SetLevel(logrus.TraceLevel)
	Log.SetOutput(io.Discard)

	Log.AddHook(&levelFileHook{
		formatter: &logrus.TextFormatter{DisableColors: true, FullTimestamp: true, TimestampFormat: "2006-01-02 15:04:05"},
		writers: map[logrus.Level]io.Writer{
			logrus.TraceLevel: newFile("log-TRACE.log"),
			logrus.DebugLevel: newFile("log-debug.log"),
			logrus.InfoLevel:  newFile("log-info.log"),
			logrus.WarnLevel:  newFile("log-warn.log"),
			logrus.ErrorLevel: newFile("log-error.log"),
		},
	})
	Log.AddHook(&consoleHook{formatter: &logrus.TextFormatter{ForceColors: true, FullTimestamp: true, TimestampFormat: "2006-01-02 15:04:05"}})

	return nil
}

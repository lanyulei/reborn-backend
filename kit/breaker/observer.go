package breaker

import "log/slog"

// LogObserver 把状态变化记成日志（Warn：打开 / 顺延；Info：半开与关闭）。
func LogObserver(log *slog.Logger) Observer { return logObserver{log: log} }

type logObserver struct{ log *slog.Logger }

// OnTransition implements Observer.
func (o logObserver) OnTransition(key string, from, to State) {
	if o.log == nil {
		return
	}
	attrs := []any{"key", key, "from", from.String(), "to", to.String()}
	switch to {
	case Open:
		o.log.Warn("breaker opened: calls are paused and will be probed after the open period", attrs...)
	case HalfOpen:
		o.log.Info("breaker half-open: letting one probe through", attrs...)
	default:
		o.log.Info("breaker closed", attrs...)
	}
}

// Observers 把多个钩子合成一个。
func Observers(obs ...Observer) Observer { return multiObserver(obs) }

type multiObserver []Observer

// OnTransition implements Observer.
func (m multiObserver) OnTransition(key string, from, to State) {
	for _, o := range m {
		if o != nil {
			o.OnTransition(key, from, to)
		}
	}
}

// ObserverFunc 函数形式的 Observer。
type ObserverFunc func(key string, from, to State)

// OnTransition implements Observer.
func (f ObserverFunc) OnTransition(key string, from, to State) { f(key, from, to) }

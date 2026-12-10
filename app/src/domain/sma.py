"""
Алгоритм SMA Crossover.

Содержит:
- SmaState  — хранит скользящее окно цен закрытия для одной пары (runId, ticker),
              отслеживает текущую торговую дату и открытую позицию,
              вычисляет торговый сигнал методом пересечения SMA.
- SmaStateRegistry — реестр состояний, изолированных по (runId, ticker).
- calculate_signal_from_candles — stateless-версия для REST API (/signals).

Параметры стратегии:
  SMA_FAST_PERIOD (default 10) — период быстрой SMA
  SMA_SLOW_PERIOD (default 30) — период медленной SMA
  Минимум свечей для расчёта: SMA_SLOW_PERIOD + 1
"""

from collections import deque
from typing import Literal


# ---------------------------------------------------------------------------
# Константы торговых сессий
# ---------------------------------------------------------------------------

BLOCKED_SESSIONS = frozenset({"FLATTEN", "OUTSIDE_MAIN_SESSION", "MAIN_SESSION_WARMUP"})


# ---------------------------------------------------------------------------
# Состояние одного инструмента в рамках одного прогона
# ---------------------------------------------------------------------------

class SmaState:
    """
    Stateful-хранилище для одной пары (runId, ticker).

    Изолирует состояние по прогонам и инструментам — состояния
    разных инструментов и прогонов не смешиваются.

    Отслеживает:
    - скользящее окно цен закрытия (slow+1 цен) отдельно для каждой торговой даты
    - текущую торговую дату (trading_date)
    - открытую позицию: +1 (лонг), -1 (шорт), 0 (нет позиции)
    """

    def __init__(self, fast: int, slow: int) -> None:
        if fast < 1 or slow <= fast:
            raise ValueError("fast must be >= 1 and slow > fast")
        self.fast = fast
        self.slow = slow
        self._prices: deque[float] = deque(maxlen=slow + 1)
        self._position: int = 0          # +1 лонг, -1 шорт, 0 нет позиции
        self._last_trading_date: str = ""

    # ------------------------------------------------------------------
    # Публичный интерфейс
    # ------------------------------------------------------------------

    @property
    def position(self) -> int:
        return self._position

    def push(self, close: float, trading_date: str) -> None:
        """Добавить новую цену закрытия и зафиксировать торговую дату."""
        self._last_trading_date = trading_date
        self._prices.append(close)

    def ready(self) -> bool:
        """True, если накоплено достаточно данных для расчёта пересечения."""
        return len(self._prices) >= self.slow + 1

    def signal(self) -> tuple[Literal["BUY", "SELL", "HOLD"], float, float, float]:
        """
        Рассчитать сигнал по текущему окну.

        Возвращает: (action, confidence, fast_sma, slow_sma)
        Вызывать только если ready() == True.

        Правила управления позицией:
        - BUY  только если позиция не открыта (position <= 0)
        - SELL только если позиция не открыта (position >= 0)
        - Иначе HOLD
        """
        prices = list(self._prices)
        prev_fast = sum(prices[-(self.fast + 1):-1]) / self.fast
        prev_slow = sum(prices[-(self.slow + 1):-1]) / self.slow
        cur_fast  = sum(prices[-self.fast:]) / self.fast
        cur_slow  = sum(prices[-self.slow:]) / self.slow

        crossover_up   = prev_fast <= prev_slow and cur_fast > cur_slow
        crossover_down = prev_fast >= prev_slow and cur_fast < cur_slow

        if crossover_up and self._position <= 0:
            return "BUY", 1.0, cur_fast, cur_slow
        if crossover_down and self._position >= 0:
            return "SELL", 1.0, cur_fast, cur_slow
        return "HOLD", 0.0, cur_fast, cur_slow

    def apply(self, action: Literal["BUY", "SELL", "HOLD"]) -> None:
        """Обновить позицию после публикации рекомендации."""
        if action == "BUY":
            self._position = 1
        elif action == "SELL":
            self._position = -1

    def set_position(self, position: int) -> None:
        """Установить целевую позицию (-1, 0, +1)."""
        self._position = position

    def needs_close(self, trading_date: str) -> bool:
        """
        Проверить, нужно ли закрыть позицию.

        Возвращает True если:
        - Есть открытая позиция
        - Торговая дата изменилась (новый торговый день)

        Закрытие позиции на следующий торговый день — правило стратегии,
        а не ограничение портфеля.
        """
        return (
            self._position != 0
            and self._last_trading_date != ""
            and trading_date != self._last_trading_date
        )

    def reset_for_new_day(self, trading_date: str) -> None:
        """Сбросить окно индикатора при смене торговой даты."""
        if self._last_trading_date and trading_date != self._last_trading_date:
            self._prices.clear()

    def close_position(self) -> None:
        """Сбросить позицию в ноль."""
        self._position = 0


# ---------------------------------------------------------------------------
# Реестр состояний по (runId, ticker)
# ---------------------------------------------------------------------------

class SmaStateRegistry:
    """
    Хранит SmaState для каждой пары (runId, ticker).

    Гарантирует изоляцию состояний разных прогонов и инструментов.
    """

    def __init__(self, fast: int, slow: int) -> None:
        self.fast = fast
        self.slow = slow
        self._states: dict[tuple[str, str], SmaState] = {}

    def get(self, run_id: str, ticker: str) -> SmaState:
        """Получить или создать состояние для пары (runId, ticker)."""
        key = (run_id, ticker)
        if key not in self._states:
            self._states[key] = SmaState(self.fast, self.slow)
        return self._states[key]


# ---------------------------------------------------------------------------
# Stateless-версия для REST API
# ---------------------------------------------------------------------------

def calculate_signal_from_candles(
    closes: list[float],
    fast: int,
    slow: int,
) -> tuple[Literal["BUY", "SELL", "HOLD"], float, float, float]:
    """
    Stateless-расчёт сигнала по готовому списку цен закрытия.

    Используется в REST-эндпоинте POST /signals.
    Возвращает: (action, confidence, fast_sma, slow_sma)
    Выбрасывает ValueError, если данных недостаточно.
    """
    if len(closes) <= slow:
        raise ValueError(
            f"Требуется минимум {slow + 1} свечей для расчёта пересечения SMA"
        )

    prev_fast = sum(closes[-(fast + 1):-1]) / fast
    prev_slow = sum(closes[-(slow + 1):-1]) / slow
    cur_fast  = sum(closes[-fast:]) / fast
    cur_slow  = sum(closes[-slow:]) / slow

    if prev_fast <= prev_slow and cur_fast > cur_slow:
        return "BUY", 1.0, cur_fast, cur_slow
    if prev_fast >= prev_slow and cur_fast < cur_slow:
        return "SELL", 1.0, cur_fast, cur_slow
    return "HOLD", 0.0, cur_fast, cur_slow
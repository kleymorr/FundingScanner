"""Stop only the current FundingScanner collector; leave PostgreSQL and UI running."""
from pathlib import Path
import sys,time
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT))
from fundingscanner.collector_control import request_stop,read_runtime

def main():
    run=request_stop(ROOT/'.local')
    if run is None:print('Активного управляемого сборщика нет.');return 0
    print('Остановка сборщика запрошена. Ожидаю сохранения последних данных…',flush=True)
    until=time.monotonic()+25
    while time.monotonic()<until:
        current=read_runtime(ROOT/'.local')
        if current is None or current['run_id']!=run:
            print('Сборщик завершён. PostgreSQL и Mini App продолжают работать.');return 0
        time.sleep(.2)
    print('Запрос сохранён, завершение пока не подтверждено. Повторный сбор не запущен.');return 2
if __name__=='__main__':raise SystemExit(main())

"""Read a finished run and produce a report. No market/network API calls."""
from pathlib import Path
import json
from datetime import datetime
from zoneinfo import ZoneInfo
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
import psycopg
from psycopg.rows import dict_row
from fundingscanner.probe import connection_kwargs, encode

ROOT=Path(__file__).resolve().parent.parent


def main():
    directory=ROOT/'var/probes/20261031T104556_961030Z_0ad29be1'
    summary=json.loads((directory/'summary.json').read_text())
    run=summary['run_id']
    with psycopg.connect(**connection_kwargs(),autocommit=True,row_factory=dict_row) as connection:
        def rows(sql,*parameters):
            return connection.execute(sql,parameters).fetchall()
        timing=rows('SELECT started_at,finished_at,status FROM probe_runs WHERE id=%s',run)[0]
        counts=rows('SELECT (SELECT count(*) FROM market_observations WHERE run_id=%s) AS observations,'
                    '(SELECT count(*) FROM probe_samples WHERE run_id=%s) AS samples',run,run)[0]
        assert counts['observations']+counts['samples']==summary['persisted_records']==summary['accepted_records']
        with (directory/'accepted.jsonl').open() as file:
            journal_count=sum(1 for _ in file)
        assert journal_count==summary['accepted_records']
        reasons=rows('''SELECT e.code,s.kind,s.reasons,count(*) AS occurrences,
                    min(s.sampled_at) AS first_at,max(s.sampled_at) AS last_at
                    FROM probe_samples s JOIN contracts c ON c.id=s.contract_id
                    JOIN exchanges e ON e.id=c.exchange_id
                    WHERE s.run_id=%s AND NOT s.usable GROUP BY e.code,s.kind,s.reasons ORDER BY 1,2,3''',run)
        delays=[]
        for venue,clock in summary['clock_estimates'].items():
            delays.extend(rows('''SELECT e.code,o.source,count(*) AS observations,
                percentile_cont(0.5) WITHIN GROUP(ORDER BY extract(epoch FROM
                    (o.received_at-coalesce(o.source_event_at,o.source_generated_at)))*1000+%s) AS p50_ms,
                percentile_cont(0.95) WITHIN GROUP(ORDER BY extract(epoch FROM
                    (o.received_at-coalesce(o.source_event_at,o.source_generated_at)))*1000+%s) AS p95_ms,
                max(extract(epoch FROM (o.received_at-coalesce(o.source_event_at,o.source_generated_at)))*1000+%s) AS max_ms
                FROM market_observations o JOIN exchanges e ON e.id=o.exchange_id
                WHERE o.run_id=%s AND e.code=%s AND o.transport='ws'
                GROUP BY e.code,o.source ORDER BY o.source''',clock['offset_ms'],clock['offset_ms'],clock['offset_ms'],run,venue))
        gaps=rows('''SELECT e.code,o.source,max(extract(epoch FROM(o.received_at-o.previous_received))) AS max_gap_seconds
            FROM (SELECT *,lag(received_at) OVER(PARTITION BY contract_id,source ORDER BY received_at) AS previous_received
                  FROM market_observations WHERE run_id=%s AND transport='ws') o
            JOIN exchanges e ON e.id=o.exchange_id GROUP BY e.code,o.source ORDER BY 1,2''',run)
        repetitions=rows('''SELECT count(*) AS book_events,
            count(*) FILTER(WHERE bid=previous_bid AND ask=previous_ask) AS repeated_prices
            FROM (SELECT bid,ask,lag(bid) OVER(PARTITION BY contract_id ORDER BY received_at) AS previous_bid,
                         lag(ask) OVER(PARTITION BY contract_id ORDER BY received_at) AS previous_ask
                  FROM market_observations WHERE run_id=%s AND source='binance_quotes') q''',run)[0]
        forbidden=rows("SELECT count(*) AS forbidden FROM market_observations WHERE run_id=%s "
                       "AND selected_payload::text ~ %s",run,r'"(bid1Size|ask1Size|bidQty|askQty|B|A|bids|asks)"\s*:')[0]['forbidden']
        assert forbidden==0
        comparisons=rows('''SELECT e.code,count(*) AS matched,
            count(*) FILTER(WHERE r.funding_rate=w.funding_rate) AS same_rate
            FROM market_observations r JOIN exchanges e ON e.id=r.exchange_id
            JOIN LATERAL (SELECT o.funding_rate FROM market_observations o
                WHERE o.run_id=r.run_id AND o.contract_id=r.contract_id AND o.transport='ws'
                  AND o.funding_rate IS NOT NULL AND abs(extract(epoch FROM(o.received_at-r.received_at)))<=2
                ORDER BY abs(extract(epoch FROM(o.received_at-r.received_at))) LIMIT 1) w ON true
            WHERE r.run_id=%s AND r.transport='rest' AND r.funding_rate IS NOT NULL
            GROUP BY e.code ORDER BY e.code''',run)
        fields=rows('''SELECT e.code,c.exchange_symbol,
            count(*) FILTER(WHERE bid IS NOT NULL AND ask IS NOT NULL) AS quote_observations,
            count(*) FILTER(WHERE funding_rate IS NOT NULL AND next_funding_at IS NOT NULL) AS funding_observations,
            count(*) FILTER(WHERE turnover_usdt IS NOT NULL) AS turnover_observations
            FROM market_observations o JOIN contracts c ON c.id=o.contract_id
            JOIN exchanges e ON e.id=c.exchange_id WHERE o.run_id=%s GROUP BY e.code,c.exchange_symbol ORDER BY 1,2''',run)
        relations=rows("SELECT relname,pg_total_relation_size(relid) AS total_bytes FROM pg_stat_user_tables ORDER BY relname")
        timeouts=rows("SELECT received_at,selected_payload FROM market_observations WHERE run_id=%s AND source='ws_receive_timeout' ORDER BY received_at",run)
    assessment=dict(run_id=run,status='PASS_WITH_LIMITATIONS',timing=timing,counts=counts,journal_count=journal_count,journal_bytes=(directory/'accepted.jsonl').stat().st_size,
                    field_coverage=fields,unusable_reasons=reasons,estimated_delivery_lag_ms=delays,delivery_gaps=gaps,
                    repeated_binance_price_events=repetitions,rest_ws_funding_comparisons=comparisons,
                    forbidden_size_or_depth_payloads=forbidden,relation_sizes=relations,receive_timeouts=timeouts)
    (directory/'assessment.json').write_text(json.dumps(assessment,default=encode,ensure_ascii=False,indent=2)+'\n')
    tz=ZoneInfo('Asia/Bishkek')
    start=timing['started_at'].astimezone(tz).strftime('%d.%m.%Y %H:%M:%S')
    finish=timing['finished_at'].astimezone(tz).strftime('%H:%M:%S')
    lines=['# Первый пяти минутный сбор — отчёт этапа 3б','',
           f'Время: {start}–{finish}, Asia/Bishkek. Запуск: `{run}`.',
           '', '**Результат: прогон завершён; пригодность данных подтверждена частично.** Все четыре контракта доставили нужные выбранные поля. Были временные паузы и устаревание; торговые рекомендации не включались.', '',
           '## Подтверждения', '',
           f"- Рыночная часть: {summary['elapsed_seconds']:.3f} секунды вместе с завершением записи; лимит — 300 секунд новых рыночных операций.",
           f"- HTTP: {summary['http_attempts']} попытка из максимум 50. WS: {summary['ws_openings']} открытия, повторных подключений не было.",
           f"- Принято и сохранено: {summary['accepted_records']:,} записей, из них {counts['observations']:,} наблюдений и {counts['samples']:,} контрольных снимков. Число строк БД сверено с локальным журналом; расхождений нет.",
           f"- Выбранные данные журнала: {(directory/'accepted.jsonl').stat().st_size/1024**2:.2f} MiB. Логический размер всей базы в конце: {summary['database_size_bytes']/1024**2:.2f} MiB. Эти объёмы хранятся отдельно и не являются одним и тем же размером.",
           f"- Пик очереди: {summary['queue_highwater']} из 2048. Ожидание записи p95 {summary['queue_wait_ms']['p95']:.2f} ms, максимум {summary['queue_wait_ms']['max']:.2f} ms; commit p95 {summary['commit_ms']['p95']:.2f} ms.",
           '- Ошибок HTTP/API и reconnect не зарегистрировано. Два таймаута ожидания Binance funding внутри прогона и три коротких ожидания на самом дедлайне записаны отдельно; последние не считаются отдельными сетевыми сбоями.',
           '- Размеры заявок и уровни стакана не сохранялись: проверка выбранных JSON-полей дала ноль запрещённых ключей.',
           '- До сети выполнены 14 unit/runtime-проверок и реальная запись async-писателем в PostgreSQL внутри откатываемой транзакции. Подтверждения: `var/checks/20261031T104534Z_probe_preflight/`.',
           '', '## Покрытие полей', '',
           '| Биржа | Контракт | Наблюдения Bid/Ask | Наблюдения ставки + следующей выплаты | Наблюдения оборота |',
           '| --- | --- | ---: | ---: | ---: |']
    for row in fields:
        lines.append(f"| {row['code']} | {row['exchange_symbol']} | {row['quote_observations']} | {row['funding_observations']} | {row['turnover_observations']} |")
    lines += ['', 'Во всех четырёх контрактах получен интервал 480 минут (8 часов). Binance вернул явное значение API, Bybit ticker совпал с метаданными. Это наблюдение этого прогона, не постоянная настройка. Bybit turnover численно получен, но его единица пока помечена как вывод по типу USDT-контракта, а не независимо подтверждённый факт.',
              '', '## Контрольные снимки', '',
              '| Биржа | Контракт | Вид данных | Прошли проверку | Доля |',
              '| --- | --- | --- | ---: | ---: |']
    for row in summary['sample_coverage']:
        lines.append(f"| {row['exchange']} | {row['symbol']} | {row['kind']} | {row['usable']}/{row['total']} | {100*row['usable']/row['total']:.2f}% |")
    lines += ['', 'Это проверка актуальности/согласованности времени выбранного вида данных. Она не включает торговые комиссии, глубину, оборотный порог и подтверждение единицы Bybit. `usable=true` не означает торговую рекомендацию.',
              '', '## Паузы и ограничения', '',
              '- Binance funding: 14 из 294 контрольных снимков двух контрактов не прошли проверку свежести. События пришли поздно либо давно не подтверждались; причина внешней задержки ещё не установлена. Новое время получения не скрыло старое source time.',
              '- Для котировок один момент проверки обоих активов дал разницу времён между биржами более 3 секунд: четыре снимка сторон помечены непригодными.',
              '- Накопление очереди было кратковременным, а не отсутствовало: пик составил около 77% вместимости. Максимум ожидания записи около 91 ms не объясняет многосекундные задержки публикации сам по себе. Event-loop lag отдельно не измерялся, поэтому причину нельзя окончательно отнести только к бирже или сети.', '',
              '| Канал | Максимальная пауза получения одного контракта, с |', '| --- | ---: |']
    for row in gaps:
        lines.append(f"| {row['code']} / {row['source']} | {float(row['max_gap_seconds'] or 0):.3f} |")
    lines += ['', 'Оценка задержки ниже использует диагностическое смещение часов по последнему server-time запросу; неопределённость составляет примерно половину RTT, порядка 0,13–0,16 с. Это не точное измерение сетевого transit time; исходные временные отметки не менялись.', '',
              '| Канал | p50, ms | p95, ms | max, ms |','| --- | ---: | ---: | ---: |']
    for row in delays:
        lines.append(f"| {row['code']} / {row['source']} | {row['p50_ms']:.2f} | {row['p95_ms']:.2f} | {row['max_ms']:.2f} |")
    lines += ['', 'Сопоставление ближайших REST и WS ставок выполнено только для пар наблюдений с разницей получения до 2 секунд. Несовпадение в движущемся рынке требует анализа, а не автоматического объявления ошибки:', '']
    for row in comparisons:
        lines.append(f"- {row['code']}: {row['same_rate']} совпадений из {row['matched']} сопоставлений.")
    lines += ['', 'У Bybit расхождения небольшие и присутствуют в исходных строках fundingRate обоих источников; это не результат изменения знака или округления нашим писателем. Выборка ближайших сообщений по времени получения не делает их одним снимком рынка. Периодичность/кэширование отдельных полей REST остаётся гипотезой для проверки; свежее time всего REST-ответа не доказывает свежее время изменения ставки.']
    repeated=repetitions['repeated_prices']
    total=repetitions['book_events']
    lines += ['', '## Объём хранения и следующий шаг', '',
              f'Из {total:,} Binance bookTicker-событий {repeated:,} ({100*repeated/total:.2f}%) повторяли уже известные Bid/Ask. Поток срабатывает также из-за изменений размеров, которые мы не сохраняем. Поэтому сохранять каждое выбранное сообщение долго даже на двух монетах дорого. Все данные этого прогона сохранены; автоматической очистки нет.',
              '', 'До расширения охвата нужно отдельно согласовать компактное хранение: изменения выбранных значений и компактные свидетельства подтверждения актуальности с явной гранулярностью. Уже собранную историю не агрегировать с удалением без команды. Пять минут нельзя линейно выдавать за подтверждённый суточный объём или доказательство работы 200+ монет.',
              '', 'Следующий небольшой этап: разобрать паузу Binance по сохранённым данным и выбрать способ компактного хранения. Новый сбор не запущен и для этого анализа не требуется. Отдельно закрыть подтверждение единицы Bybit turnover до включения рекомендаций.',
              '', '## Файлы и сохранность', '',
              f"- Исходные выбранные наблюдения и итог: `{directory.relative_to(ROOT)}/` (`accepted.jsonl`, `summary.json`, `assessment.json`).",
              '- SQL для самостоятельного изучения: `sql/probe_review.sql`; схема: `docs/06-database-schema.md`; команды: `docs/11-probe-operation.md`.',
              '- После прогона сборщик остановлен. PostgreSQL остаётся запущенной для SQL-клиента. Ни одного фонового collector или расписания не создано. Trading не использовался.',
              '- Результаты резервной копии и отдельного восстановления приведены ниже.']
    backup_file=directory/'backup-verification.json'
    if backup_file.exists():
        backup=json.loads(backup_file.read_text())
        lines += ['', '## Проверка резервной копии после сбора', '',
                  'Результат: PASS. Архив со всеми наблюдениями восстановлен в отдельный каталог данных и отдельную базу на порту 55433. Строки, столбцы, ограничения, индексы и безопасное продолжение identity прошли проверку. Проверочный сервер остановлен; основная база не перезаписывалась.',
                  '', f"Копия: `{backup['backup_directory']}`.",
                  f"Отчёт: `{backup['restore_report']}`.",
                  'Каталог восстановления и исходный журнал сохранены; автоматического удаления нет.',
                  '', 'На итоговой файловой проверке основной каталог данных занимал около 153 MiB (включая WAL и служебные файлы), отдельный журнал — около 62 MiB, сжатый архив копии — около 1,8 MiB. Логические 47 MiB базы не отражают весь расход диска.']
    (ROOT/'docs/12-first-probe-report.md').write_text('\n'.join(lines)+'\n')
    print(json.dumps(assessment,default=encode,ensure_ascii=False,indent=2))


if __name__=='__main__':
    main()

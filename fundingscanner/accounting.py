"""Versioned admission identities. This never repairs historical counters."""
def validate_accounting(summary):
    if summary.get('accounting_version')!=2:raise ValueError('unsupported_accounting_version')
    attempted=summary['input_attempt_counts'];admitted=summary['input_admitted_counts'];rejected=summary['input_rejected_counts']
    sources=summary['source_counts'];source_attempts=summary['source_attempt_counts'];source_rejected=summary['source_rejected_counts']
    for counts in (attempted,admitted,rejected,sources,source_attempts,source_rejected):
        if any(type(n) is not int or n<0 for n in counts.values()):raise ValueError('invalid_counter')
    for table in set(attempted)|set(admitted)|set(rejected):
        if attempted.get(table,0)!=admitted.get(table,0)+rejected.get(table,0):raise ValueError('input_identity')
    for key in set(sources)|set(source_attempts)|set(source_rejected):
        if source_attempts.get(key,0)!=sources.get(key,0)+source_rejected.get(key,0):raise ValueError('source_identity')
    if sum(sources.values())!=admitted.get('observation',0) or sum(source_rejected.values())!=rejected.get('observation',0):raise ValueError('observation_identity')
    if sum(admitted.values())!=summary['incoming_records'] or summary['normal_inputs']+summary['shutdown_inputs']!=summary['incoming_records']:raise ValueError('admitted_identity')
    if sum(summary['rejection_reasons'].values())!=sum(rejected.values()):raise ValueError('rejection_identity')
    limits=summary['event_limits']
    if not (0<=summary['normal_inputs']<=limits['input_events_max'] and 0<=summary['shutdown_inputs']<=limits['shutdown_inputs_max'] and
            0<=summary['shutdown_records']<=limits['shutdown_records_reserve'] and
            summary['shutdown_records']<=summary['accepted_records']<=limits['persisted_records_max']):raise ValueError('limit_identity')
    if summary['encoding_failures'] or summary['finalization_error']:raise ValueError('incomplete_encoding')
    return dict(version=2,result='PASS',attempted=sum(attempted.values()),admitted=sum(admitted.values()),rejected=sum(rejected.values()))

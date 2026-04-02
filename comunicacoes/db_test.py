with data_filtrada as (
  select 
    ag.id,
    ag.id_funcionario,
    ag.id_status_atual,
    ag.id_cliente,
    ag.id_prestador,
    ag.company_id,
    ag.id_tipoexame,
    ag.dt_create - INTERVAL '3 hours' as data_criacao,
    as2_min.min_dt_create - INTERVAL '3 hours' as data_status_agendado,
    ag.data_sugestao_inicial - INTERVAL '3 hours' as data_sugestao_inicial,
    ag.data_segestao_final - INTERVAL '3 hours' as data_sugestao_final,
    ap.data_agendamento - INTERVAL '3 hours' as data_agendamento,
    ap2.data_agendamento - INTERVAL '3 hours' as data_agendamento_exame_clinico,
    ag.dt_delete - INTERVAL '3 hours' as data_delete,
    ap.id_procedimento,
    ag.user_responsavel_id,
    ag.usa_reserva_horario,
    ag.sequencial_ficha
  from agendamentos ag
  left join agendamento_procedimento ap 
    on ag.id = ap.id_agendamento and ap.dt_delete is null
  left join agendamento_procedimento ap2 
    on ag.id = ap2.id_agendamento and ap2.id_procedimento in (720, 13965) and ap2.dt_delete is null
  left join companies c 
    on c.id = ag.company_id
  left join configuracoes_sla cs on cs.id_empresa = c.id and cs.ativo = true
  left join (
      select  
          id_agendamento,
          min(dt_create) as min_dt_create
      from agendamento_status
      where id_status = 8
      group by id_agendamento
  ) as2_min 
    on ag.id = as2_min.id_agendamento
  where 1 = 1 
    and ag.dt_delete is null 
    and ap.dt_delete is null
    and ag.company_id in (1, 17)
    and ag.data_sugestao_inicial > '1970-01-01 03:00:00.000'
    and (ap.data_agendamento < '2099-01-01 00:00:00.000' or ap.data_agendamento is null)
    and ag.dt_update > current_date - interval '5 day'
),
minutos_validos as (
  select *,
    (
      select sum(
        case 
          when extract(dow from generate_series) between 1 and 5 then 1
          else 0
        end
      ) 
      from generate_series(data_criacao, data_status_agendado, '1 minute'::interval)
    ) as minutos_criacao_status_agendado
  from data_filtrada
)
select *
from minutos_validos;

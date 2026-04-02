# SQL de busca por status de agendamentos

Esse SQL busca os diferentes status de agendamentos que qualquer agendamento jah passou ao longo de sua vida.

Eh trazido tambem dados do agendamento (cliente, fornecedor, etc, etc)

```sql
select
	t.id as id_agendamento_status,
	t.descricao as descricao_agendamento_status,
	t.dt_create as data_criacao_agendamento_status,
	t.dt_update as data_atualizacao_agendamento_status,
	t.dt_delete as data_delete_agendamento_status,
	t.user_id as id_usuario,
	u.name as nome_usuario,
	t.id_agendamento as id_agendamento,
	t.dt_create_agendamento as data_criacao_agendamento,
	a.company_id as id_companhia,
	c3.name as nome_companhia,
	a.id_cliente as id_cliente,
	c.name as nome_cliente,
	c.grupo as grupo_cliente,
	a.id_funcionario as id_funcionario,
	c2.name as nome_funcionario,
	a.id_prestador as id_prestador,
	f.name as nome_prestador,
	t.id_status as id_status ,
	sa.descricao as descricao_status
from
	duon_datalake_2.agendamento_status t
	left join duon_datalake_2.status_agendamento sa 
	on sa.id = t.id_status 
	left join (
		select distinct
			id,
			id_cliente,
			id_funcionario,
			id_prestador,
			company_id
		from duon_datalake_2.agendamentos a 
	) a
	on a.id = t.id_agendamento 
	left join duon_datalake_2.usuarios u 
		on u.id = t.user_id
	left join duon_datalake_2.clientes c 
		on c.id = a.id_cliente 
	left join duon_datalake_2.colaboradores c2 
		on c2.id = a.id_funcionario 
	left join (select distinct id, name from duon_datalake_2.fornecedores) f 
		on f.id = a.id_prestador 
	left join duon_datalake_2.companias c3 
		on c3.id = a.company_id 
where a.company_id in (1,17)
```
        
Codigos para busca por contagem de status por agendamento e por status de um agendamento especifico

```sql
with tb as (
select
	t.id as id_agendamento_status,
	t.descricao as descricao_agendamento_status,
	t.dt_create as data_criacao_agendamento_status,
	t.dt_update as data_atualizacao_agendamento_status,
	t.dt_delete as data_delete_agendamento_status,
	t.user_id as id_usuario,
	u.name as nome_usuario,
	t.id_agendamento as id_agendamento,
	t.dt_create_agendamento as data_criacao_agendamento,
	a.company_id as id_companhia,
	c3.name as nome_companhia,
	a.id_cliente as id_cliente,
	c.name as nome_cliente,
	c.grupo as grupo_cliente,
	a.id_funcionario as id_funcionario,
	c2.name as nome_funcionario,
	a.id_prestador as id_prestador,
	f.name as nome_prestador,
	t.id_status as id_status ,
	sa.descricao as descricao_status
from
	duon_datalake_2.agendamento_status t
	left join duon_datalake_2.status_agendamento sa 
	on sa.id = t.id_status 
	left join (
		select distinct
			id,
			id_cliente,
			id_funcionario,
			id_prestador,
			company_id
		from duon_datalake_2.agendamentos a 
	) a
	on a.id = t.id_agendamento 
	left join duon_datalake_2.usuarios u 
		on u.id = t.user_id
	left join duon_datalake_2.clientes c 
		on c.id = a.id_cliente 
	left join duon_datalake_2.colaboradores c2 
		on c2.id = a.id_funcionario 
	left join (select distinct id, name from duon_datalake_2.fornecedores) f 
		on f.id = a.id_prestador 
	left join duon_datalake_2.companias c3 
		on c3.id = a.company_id 
where a.company_id in (1,17)
) 
select * from tb where id_agendamento = 251222 order by data_criacao_agendamento_status 

select 
	id_agendamento,
	count(*)
from tb
	group by id_agendamento 
order by count(*) desc


```
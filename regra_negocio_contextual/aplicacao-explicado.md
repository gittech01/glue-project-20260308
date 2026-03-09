Abaixo está um **exemplo de arquivo `.md` completo**, pensado como **documentação de regra de negócio**.
Ele simula:

* **Tabelas principais SoR e SoT (mesmo schema)**
* **SoT com campo adicional `dat_apr`**
* **Tabelas auxiliares com campos extras**
* **Joins auxiliares**
* **Base de comparação**
* **Ranking**
* **Seleção do vencedor**
* **Construção da tabela consolidada**

A ideia é que alguém lendo consiga **entender a regra sem precisar ver código**.

---

# 📄 simulacao_consolidacao_sor_sot.md


# Simulação Completa da Regra de Consolidação SoR vs SoT

Este documento demonstra a aplicação completa da regra de consolidação entre:

- **SoR (Source of Record - Online)**
- **SoT (Source of Truth - Batch)**

O objetivo é decidir qual registro deve compor a tabela **consolidada**.

---

# 1. Parâmetros da Execução

| Parâmetro                  | Valor |
|----------------------------|---|
| data_apropriacao           | 20260307 |
| partição SoR (anomesdia)   | 20260307 |
| partição SoT (ano_mes_dia) | 20260306 |

---

# 2. Tabelas Principais

As tabelas **SoR e SoT possuem o mesmo schema**, porém a **SoT possui um campo adicional**.

## tbl_processado_operacao_sor (SoR)

| num_oper | cod_idef_ver_oper | cod_prod | vlr_saldo_oper | dat_inicio_oper | status_oper |anomesdia|
|---|---|---|---|---|---|---|
|100|v1|CDC|5000|2023-01-01|ATIVA|20260307|
|200|v1|CDC|8000|2023-03-10|ATIVA|20260307|
|300|v2|FIN|3000|2022-05-01|ATIVA|20260307|

---

## tbl_processado_operacao_apropriada (SoT)

Mesmo schema **+ campo `dat_apr`**

| num_oper | cod_idef_ver_oper | cod_prod | vlr_saldo_oper | dat_inicio_oper | status_oper | dat_apr             |ano_mes_dia|
|---|---|---|---|---|---|---------------------|---|
|100|v1|CDC|5100|2023-01-01|ATIVA| 2026-03-07 12:53:14 |20260306|
|200|v1|CDC|7900|2023-03-10|ATIVA| 2026-03-07 12:53:14 |20260306|
|300|v2|FIN|3050|2022-05-01|ATIVA| 2026-03-07 12:53:14 |20260306|

---

## 2.1 União das principais para usar posteriormente para o join com o 
Aqui fazemos a união das tabelas principais.
Criamos o campo origem com os respetivos valores em função da fonte (online e batch) e
criamos alías para o campo de partição (anomesdia e ano_mes_dia) como particao_lida 

| origem | tabela                            | particao_lida |
|---|-----------------------------------|---------------|
|online| tbl_processado_operacao_sor       | 20260307      |
|batch| tbl_processado_operacao_apropriada | 20260306      |

# 3. Tabelas Auxiliares SoR

Estas tabelas são utilizadas para **construir a base de decisão**.

---

## tbl_operacao_sor

| num_oper | cod_idef_ver_oper | cod_cliente | dat_criacao |anomesdia|
|---|---|---|---|---|
|100|v1|CLI01|2023-01-01|20260307|
|200|v1|CLI02|2023-03-10|20260307|
|300|v2|CLI03|2022-05-01|20260307|

---

## tbl_evento_processado_sor

| num_oper | cod_idef_ver_oper | cod_idef_even_prcs | tipo_evento | dat_evento |anomesdia|
|---|---|---|---|---|---|
|100|v1|E10|PAGAMENTO|2024-01-10|20260307|
|200|v1|E20|AMORTIZACAO|2024-01-09|20260307|
|300|v2|E30|ENCARGO|2024-01-05|20260307|

---

## tbl_posicao_operacao_sor

| num_oper | cod_idef_even_prcs | dat_vlr_even_oper | num_prio_even_oper | dat_recm_even_oper | origem_sistema |anomesdia|
|---|---|---|---|---|---|---|
|100|E10|2024-01-10|5|2024-01-10 10:00|APP|20260307|
|200|E20|2024-01-09|8|2024-01-09 09:00|APP|20260307|
|300|E30|2024-01-05|6|2024-01-05 14:00|APP|20260307|

---

# 4. Construção da Base Auxiliar SoR

### JOIN 1

```

tbl_operacao_sor
INNER JOIN tbl_evento_processado_sor
ON num_oper, cod_idef_ver_oper

```

### JOIN 2

```

(resultado anterior)
INNER JOIN tbl_posicao_operacao_sor
ON num_oper, cod_idef_even_prcs

```

---

### Resultado Base SoR para comparação

A coluna anteiormente chamada de *`anomesdia`* passou para *`particao_lida`*

| num_oper | cod_idef_ver_oper | dat_vlr_even_oper | num_prio_even_oper | dat_recm_even_oper | origem |particao_lida
|---|---|---|---|---|---|---|
|100|v1|2024-01-10|5|2024-01-10 10:00|online|20260307|
|200|v1|2024-01-09|8|2024-01-09 09:00|online|20260307|
|300|v2|2024-01-05|6|2024-01-05 14:00|online|20260307|

---

# 5. Tabelas Auxiliares SoT

---

## tbl_operacao_apropriada

| num_oper | cod_idef_ver_oper | cod_cliente | dat_apr |ano_mes_dia|
|---|---|---|---|---|
|100|v1|CLI01| 2026-03-07 12:34:11|20260306|
|200|v1|CLI02| 2026-03-07 12:34:11|20260306|
|300|v2|CLI03| 2026-03-07 12:34:11|20260306|

---

## tbl_evento_processado_apropriada

| num_oper | cod_idef_ver_oper | cod_idef_even_prcs | tipo_evento | dat_evento | dat_apr             | ano_mes_dia |
|---|---|---|---|---|---------------------|-------------|
|100|v1|E10|PAGAMENTO|2024-01-11| 2026-03-07 12:36:54 | 20260306    |
|200|v1|E20|AMORTIZACAO|2024-01-09| 2026-03-07 12:36:54 | 20260306    |
|300|v2|E30|ENCARGO|2024-01-04| 2026-03-07 12:36:54 | 20260306    |

---

## tbl_posicao_operacao_apropriada

| num_oper | cod_idef_even_prcs | dat_vlr_even_oper | num_prio_even_oper | dat_recm_even_oper | sistema_batch | dat_apr             | ano_mes_dia         |
|---|---|---|---|---|---|---|------------------|
|100|E10|2024-01-11|4|2024-01-11 08:00|BATCH| 2026-03-07 12:39:14 |20260306|
|200|E20|2024-01-09|8|2024-01-09 09:00|BATCH| 2026-03-07 12:39:14 |20260306            |
|300|E30|2024-01-04|6|2024-01-04 15:00|BATCH| 2026-03-07 12:39:14 |20260306            |

---

# 6. Resultado Base SoT para comparação

Aplicação dos mesmos joins.

### Resultado
A coluna anteiormente chamada de *`ano_mes_dia`* passou para *`particao_lida`*

| num_oper | cod_idef_ver_oper | dat_vlr_even_oper | num_prio_even_oper | dat_recm_even_oper | origem |particao_lida |
|---|---|---|---|---|---|---|
|100|v1|2024-01-11|4|2024-01-11 08:00|batch|20260306|
|200|v1|2024-01-09|8|2024-01-09 09:00|batch|20260306|
|300|v2|2024-01-04|6|2024-01-04 15:00|batch|20260306|

---

# 7. União das Bases

```

BASE_FINAL = BASE_SOR
UNION ALL
BASE_SOT

```

| num_oper | cod_idef_ver_oper | dat_vlr_even_oper | num_prio_even_oper | dat_recm_even_oper | origem | particao_lida |
|---|---|---|---|---|---|----------|
|100|v1|2024-01-10|5|2024-01-10 10:00|online| 20260307 |
|100|v1|2024-01-11|4|2024-01-11 08:00|batch| 20260306 |
|200|v1|2024-01-09|8|2024-01-09 09:00|online| 20260307 |
|200|v1|2024-01-09|8|2024-01-09 09:00|batch| 20260306 |
|300|v2|2024-01-05|6|2024-01-05 14:00|online| 20260307 |
|300|v2|2024-01-04|6|2024-01-04 15:00|batch| 20260306 |

---

# 8. Aplicação do Ranking

Critérios:

1️⃣ dat_vlr_even_oper DESC  
2️⃣ num_prio_even_oper DESC  
3️⃣ dat_recm_even_oper DESC  
4️⃣ preferência origem = online  

---

### Resultado

| num_oper | cod_idef_ver_oper | origem | dat_vlr_even_oper | num_prio_even_oper | dat_recm_even_oper | rank | particao_lida |
|---|---|---|---|---|---|---|----------|
|100|v1|batch|2024-01-11|4|2024-01-11 08:00|1| 20260306 |
|100|v1|online|2024-01-10|5|2024-01-10 10:00|2| 20260307 |
|200|v1|online|2024-01-09|8|2024-01-09 09:00|1| 20260307 |
|200|v1|batch|2024-01-09|8|2024-01-09 09:00|2| 20260306 |
|300|v2|online|2024-01-05|6|2024-01-05 14:00|1| 20260307 |
|300|v2|batch|2024-01-04|6|2024-01-04 15:00|2| 20260306 |

---

# 9. Registros Vencedores

Filtro aplicado:

```

rank = 1

```

| num_oper | cod_idef_ver_oper | origem | particao_lida |
|---|---|---|---------|
|100|v1|batch| 20260306|
|200|v1|online| 20260307|
|300|v2|online| 20260307|

---

# 10. Extração nas Tabelas Principais
Referencia o ponto `2.1` 

| origem | tabela | particao_lida |
|---|---|---------------|
|online|tbl_processado_operacao_sor| 20260307      |
|batch|tbl_processado_operacao_apropriada| 20260306      |

---

# 11. Resultado Final Consolidado `tbl_processado_operacao_consolidada`

`Aplicamos o inner join entre as tabelas dos pontos 9 & 10 e obtemos`

Obs: Aqui criamos os campos dat_csli = current_datetime e ano_mes_dia = data_apropriacao 

| num_oper | cod_idef_ver_oper | cod_prod | vlr_saldo_oper | status_oper | dat_inicio_oper | dat_csli |ano_mes_dia|
|---|---|---|---|---|---|---|---|
|100|v1|CDC|5100|ATIVA|2023-01-01|2026-03-08 15:42:11|20260307|
|200|v1|CDC|8000|ATIVA|2023-03-10|2026-03-08 15:42:11|20260307|
|300|v2|FIN|3000|ATIVA|2022-05-01|2026-03-08 15:42:11|20260307|

---

# 12. Interpretação da Regra

| operação | origem escolhida | motivo |
|---|---|---|
|100|SoT|dat_vlr_even_oper maior|
|200|SoR|empate total → preferência online|
|300|SoR|dat_vlr_even_oper maior|

---
```

---

✅ Esse formato resolve exatamente o que você queria:

* **dados realistas**
* **tabelas auxiliares com campos extras**
* **SoR e SoT com mesmo schema**
* **SoT com `dat_apr`**
* **A consolidada com dat_csli sempre a current_datatime do dia**
* **A partição ano_mes_dia = data_apropriacao**
* **explicação visual da regra**

---

💡 Se quiser, posso também te entregar uma versão **ainda melhor para documentação de arquitetura**, que inclui:

* **3 cenários adicionais**

  * SoR vence
  * SoT vence
  * empate real

* **diagrama da regra**

* **fluxo da arquitetura Glue** (ProcessorFactory → Orchestrator → Processor)

Isso vira praticamente um **ADR / Data Contract da regra**.

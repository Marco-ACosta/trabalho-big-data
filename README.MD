# Trabalho Big Data

Este trabalho implementa um pipeline de dados utilizando **Apache Spark**, **Delta Lake** e armazenamento de objetos utilizando **Silo** em containers Docker.

O notebook [Atividade_Pos_Big_data.ipynb](Atividade_Pos_Big_data.ipynb) contem o gerador de dados que gera uma base de vendas de 1.000.000 de registros com erros simulados, e processa os dados até a camada gold em Esquema Estrela e tabela agregada para BI.

---

## 1. Estrutura do Repositório

- [Atividade_Pos_Big_data.ipynb](Atividade_Pos_Big_data.ipynb): notebook com a geração de dados e o pipeline completo.
- [docker-compose.yml](docker-compose.yml): definição dos containers `silo`, `createbuckets` e `jupyter-spark`.
- [config/](config/): arquivos de configuração montados no container Spark:
  - [spark-defaults.conf](config/spark-defaults.conf)
  - [log4j2.properties](config/log4j2.properties)
  - [hadoop-metrics2.properties](config/hadoop-metrics2.properties)
- [requirements.txt](requirements.txt): dependências Python (`pyspark==3.5.3`, `delta-spark==3.2.0`, `ipykernel`).

---

## 2. Fluxo e Arquitetura das Camadas

```text
Landing (CSV) ──▶ Bronze (Delta) ──▶ Silver (Delta) ──▶ Gold (Delta - Star Schema + BI)
```

### 2.1. Landing

- **Caminho:** `s3a://lakehouse/landing/vendas_cruas_csv`
- **Formato:** CSV

### 3.2. Bronze

- **Caminho:** `s3a://lakehouse/bronze/vendas`
- **Formato:** Delta Lake
- **Volume:** `1.010.000` registros
- **Processos realizados:**
  - Leitura dos arquivos CSV da Landing.
  - Inclusão de `data_hora_ingestao` e `arquivo_origem`.
  - Gravação em modo `overwrite` preservando os valores e tipos originais (`string`).

### 2.3. Silver

- **Caminho:** `s3a://lakehouse/silver/vendas`
- **Formato:** Delta Lake
- **Particionamento:** `partitionBy('filial_uf')`
- **Processos realizados:**
  - Remoção de duplicidades por `id_venda`.
  - Conversão de tipos: `id_venda` (`long`), `quantidade` (`int`), `preco_unitario` (substituindo `,` por `.` para `double`) e `desconto` (`double`).
  - Padronização de `categoria` (`Eletrônicos`, `Livros`, `Informática`, `Casa`, `Esporte` e `Não informado` para nulos).
  - Filtragem mantendo `id_venda IS NOT NULL`, `quantidade > 0` e `preco_unitario > 0`.
  - Cálculo de `valor_bruto` (`round(quantidade * preco_unitario, 2)`) e `valor_liquido` (`round(valor_bruto * (1 - desconto), 2)`).
  - Inclusão de `data_hora_processamento` (`current_timestamp()`).
  - Carga via `MERGE` por `id_venda` quando a tabela Delta já existe.
  - Validações com `assert` garantindo unicidade de `id_venda` e `valor_liquido <= valor_bruto`.

### 3.4. Gold

- **Caminho base:** `s3a://lakehouse/gold/`
- **Formato:** Delta Lake

#### Esquema Estrela

1. `dim_categoria` (`s3a://lakehouse/gold/dim_categoria`): `id_categoria`, `categoria`.
2. `dim_filial` (`s3a://lakehouse/gold/dim_filial`): `id_filial`, `filial_uf`.
3. `dim_forma_pagamento` (`s3a://lakehouse/gold/dim_forma_pagamento`): `id_forma_pagamento`, `forma_pagamento`.
4. `fato_vendas` (`s3a://lakehouse/gold/fato_vendas`): `id_venda`, `id_categoria`, `id_filial`, `id_forma_pagamento`, `quantidade`, `preco_unitario`, `desconto`, `valor_bruto`, `valor_liquido`.

#### Tabela Agregada para BI

- `vendas_por_filial_categoria` (`s3a://lakehouse/gold/vendas_por_filial_categoria`): agrupada por `filial_uf` e `categoria` com `total_vendas`, `total_itens`, `faturamento_bruto`, `faturamento_liquido` e `ticket_medio`.

---

## 4. Como Executar e Visualizar os Dados Gerados

### Passo 1: Subir os containers

No diretório raiz do projeto, execute:

```bash
docker compose up -d
```

Verifique se os serviços estão ativos:

```bash
docker compose ps -a
```

### Passo 2: Executar o notebook

- **Pelo JupyterLab:** acesse `http://localhost:8888`, informe o token `aula123`, entre na pasta `work/` e execute todas as células de [Atividade_Pos_Big_data.ipynb](Atividade_Pos_Big_data.ipynb).
- **Pelo VSCode:** no seletor de kernel do notebook, escolha **Select Another Kernel...** → **Existing Jupyter Server...** e informe `http://localhost:8888/?token=aula123`.

### Passo 3: Visualizar os dados gerados

#### Opção 1: Console Web Silo

1. Acesse `http://localhost:9001`.
2. Faça login com usuário `admin` e senha `password123`.
3. navegue pelos buckets:
   - `lakehouse/landing/vendas_cruas_csv/` (CSVs brutos)
   - `lakehouse/bronze/vendas/` (Delta Lake + `_delta_log/`)
   - `lakehouse/silver/vendas/` (partições `filial_uf=PR`, `RS`, `SC`, `SP` + `_delta_log/`)
   - `lakehouse/gold/` (`dim_categoria`, `dim_filial`, `dim_forma_pagamento`, `fato_vendas`, `vendas_por_filial_categoria`)

#### Opção 3: Spark Web UI

Com a `SparkSession` ativa no notebook, acesse `http://localhost:4040` para acompanhar jobs, stages e planos de execução.

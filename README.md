# 💬 Chat Distribuído com Relógios Vetoriais

Projeto desenvolvido para a Avaliação M1 da disciplina de **Sistemas Distribuídos (2026)** do curso de Ciência da Computação da **Universidade do Vale do Itajaí (UNIVALI)**.

O chat é implementado em Python. Cada participante é um processo independente que se comunica com os demais por sockets TCP.

---

## 🎯 Objetivo

Implementar um chat distribuído com mensagens privadas e de grupo, permitindo observar a causalidade dos eventos, a entrega de mensagens de grupo em ordem total, a eleição de um novo líder e a captura de um estado global consistente.

## 🧱 Estrutura de Arquivos

```text
trabalho_M1/
├── no.py                  # Processo do nó e interface de terminal
├── iniciar.py             # Inicialização e validação de cenários automáticos
├── gerar_config.py        # Geração do catálogo de nós
├── limpar_nos.py          # Encerramento de nós e limpeza das saídas temporárias
├── runtime_utils.py       # Controle de processos e arquivos de execução
├── nos.json               # Catálogo com IDs, endereços e portas
├── distributed/
│   ├── __init__.py
│   ├── clock.py           # Relógio vetorial
│   └── network.py         # Transporte TCP e ordenação FIFO por canal
├── evidencias/            # Logs, snapshots e resumos dos testes do trabalho
├── logs/                  # Logs gerados durante a execução
├── snapshots/             # Estados globais exportados em JSON
└── README.md
```

## ⚙️ Como Executar

Use o **Python 3.12**. O projeto usa apenas a biblioteca padrão. Execute os comandos na pasta que contém `no.py`. Se seu sistema usar `python3` para chamar o Python, substitua `python` nos exemplos.

### Execução manual

Gere a configuração para três nós. Por padrão, eles usam `127.0.0.1` e as portas TCP `5001` a `5003`.

```bash
python gerar_config.py --nos 3
```

Abra três terminais na mesma pasta e execute um comando em cada terminal.

```bash
python no.py --id 1 --config nos.json
python no.py --id 2 --config nos.json
python no.py --id 3 --config nos.json
```

### Execução automática

O primeiro comando testa a ordem de entrega e a captura do estado global com 15 nós. O segundo simula a queda do líder e verifica a eleição do nó 14 e a entrega de uma mensagem de grupo após a troca de líder.

```bash
python iniciar.py --nos 15 --demo --duracao 25
python iniciar.py --nos 15 --demo --falha-lider --duracao 30
```

Execute um teste por vez. Cada teste automático encerra nós antigos da mesma pasta, reescreve `nos.json` e limpa `logs/` e `snapshots/`. A geração manual da configuração também limpa essas saídas por padrão. Para encerrar nós remanescentes e preservar os resultados da última execução, use `python limpar_nos.py --manter-saidas`.

## ✅ Funcionalidades

- **Mensagens privadas** enviadas diretamente ao nó de destino por TCP.
- **Mensagens de grupo** numeradas pelo sequenciador e difundidas por conexões TCP individuais. Os nós entregam as mensagens pela mesma sequência global.
- **Relógios vetoriais** para acompanhar a relação causal entre eventos em processos diferentes.
- **Eleição Bully** após a detecção de falha por ausência de heartbeat. O nó ativo de maior ID assume como sequenciador.
- **Snapshot Chandy–Lamport** para registrar os estados locais dos nós e as mensagens em trânsito nos canais, com exportação em JSON.

A composição do grupo é fixa durante a execução. A recuperação de uma mensagem difundida apenas a parte dos nós antes da queda do sequenciador fica fora do escopo do projeto.

## 💻 Interface de Comando

| Comando | Ação |
| --- | --- |
| `private <id> <texto>` | Envia uma mensagem privada ao nó indicado. |
| `group <texto>` | Envia uma mensagem de grupo com ordenação total. |
| `status` | Mostra a ordem local e global, o relógio vetorial e o buffer. |
| `snapshot` | Inicia a captura do estado global. |
| `leader` | Mostra o líder conhecido pelo nó. |
| `election` | Inicia uma eleição Bully. |
| `help` | Lista os comandos disponíveis. |
| `quit` | Encerra o nó atual. |

## 📚 Conceitos Praticados

- Comunicação entre processos independentes com sockets TCP e canais FIFO.
- Causalidade com relógios vetoriais e ordem total com um sequenciador.
- Detecção de falhas por heartbeat e eleição de líder com Bully.
- Captura de estado global consistente com Chandy–Lamport.

## 🧪 Exemplo de Execução

Com os três nós ativos, digite no terminal do nó 1:

```text
private 2 Olá, nó 2!
group Olá, pessoal!
status
snapshot
```

A mensagem privada é recebida pelo nó 2. A mensagem de grupo aparece nos três nós com o mesmo número de sequência global. Após a conclusão da captura, o arquivo JSON fica em `snapshots/`.

A pasta [`evidencias/`](evidencias/) reúne resultados das demonstrações com 3, 8 e 15 nós e dos testes de falha do líder com 5 e 15 nós.

## 👨‍💻 Autores

- Jallison Alfredo Jimenez
- Bernardo Victoria Escobar Silva
- Gabriel Santos Bortoloci

## 📝 Licença

Projeto acadêmico. O pacote original não inclui um arquivo de licença.

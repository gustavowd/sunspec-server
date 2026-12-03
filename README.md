# SunSpec Server

Servidor de exemplo SunSpec sobre Modbus TCP, escrito em Rust. Ele disponibiliza
modelos simulados em memória usando a biblioteca `sunspec-models`.

## Requisitos

- Rust e Cargo compatíveis com as dependências do projeto.
- Acesso à internet para obter as dependências do crates.io e do repositório Git
  do `tokio-modbus`.

## Executar

Na raiz do projeto:

```sh
cargo run
```

O servidor escuta em `127.0.0.1:5502`, acessível apenas na própria máquina.
Para interrompê-lo, use `Ctrl+C`. O endereço e os valores iniciais são definidos
em [src/main.rs](src/main.rs).

## Modelos simulados

Os modelos são disponibilizados nesta ordem:

| Endereço inicial | Conteúdo |
| --- | --- |
| 40000 | Assinatura SunSpec (`0x5375`, `0x6e53`) |
| 40002 | Modelo 1: informações do dispositivo |
| 40070 | Modelo 213: medições |
| 40196 | Modelo 160: dois blocos, com `DCA` inicial de 125 e 130 |
| 40246 | Marcador de fim (`0xffff`, `0x0000`) |

O ponto `A` do modelo 213 começa em `8.5` e aumenta `0.1` a cada segundo,
independentemente das leituras. A simulação também atualiza `VA` quando a
corrente atinge aproximadamente 10. Os dados ficam somente em memória e são
reiniciados ao iniciar o servidor.

## Acesso Modbus

Configure um cliente Modbus TCP para `127.0.0.1`, porta `5502`. Uma leitura de
dois holding registers a partir do endereço **40000** retorna a assinatura
SunSpec. Os endereços acima são os valores enviados nas requisições; clientes
que usam numeração humana de registradores podem exigir um ajuste de endereço.

Operações implementadas:

- **Read Holding Registers** (`0x03`): de 1 a 125 registradores.
- **Write Multiple Registers** (`0x10`): de 1 a 123 registradores.

As escritas devem abranger pontos completos e graváveis de um único modelo.
Por exemplo, `DA` do modelo 1 está no endereço 40068 e é gravável; `Mn` é
somente leitura. Tentativas inválidas retornam exceções Modbus. Outras funções
não são implementadas.

## Testes

```sh
cargo test
```

"""Cliente de terminal do Gerenciador Distribuído de Tarefas.

O módulo tem duas camadas: ``TaskClient`` cuida da rede e pode ser reutilizado
por outras interfaces; ``run_shell`` transforma comandos digitados pelo usuário
em requisições do protocolo GDT/1.0.
"""

from __future__ import annotations

import argparse
import queue
import shlex
import socket
import threading
import uuid
from typing import Any

from protocol import ProtocolError, encode_message, make_message, read_message


class ServerError(RuntimeError):
    """Representa uma resposta ERROR recebida pelo protocolo."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


class TaskClient:
    """Gerencia a conexão TCP e correlaciona requisições com respostas.

    A thread principal envia comandos e espera a resposta em uma fila privada.
    Uma segunda thread lê continuamente o socket. Ela encaminha respostas para
    a fila da requisição correta e eventos espontâneos para ``events``.
    """

    def __init__(self, host: str, port: int, timeout: float = 10.0) -> None:
        # Endereço do processo servidor e prazo máximo para cada resposta.
        self.host = host
        self.port = port
        self.timeout = timeout
        self.socket: socket.socket | None = None
        self._stream: Any = None
        self._reader: threading.Thread | None = None
        # Event é uma flag segura entre threads: set = cliente em execução.
        self._running = threading.Event()
        # Evita que duas threads misturem bytes caso enviem ao mesmo tempo.
        self._send_lock = threading.Lock()
        # Cada request_id aponta para a fila que aguarda aquela resposta.
        self._pending: dict[str, queue.Queue[dict[str, Any]]] = {}
        self._pending_lock = threading.Lock()
        # EVENTs não pertencem a uma requisição e usam uma fila separada.
        self.events: queue.Queue[dict[str, Any]] = queue.Queue()

    def connect(self, username: str) -> dict[str, Any]:
        """Abre o socket, inicia a recepção e realiza HELLO/WELCOME."""
        if self.socket is not None:
            raise RuntimeError("cliente já conectado")
        # create_connection resolve o endereço e estabelece a conexão TCP.
        self.socket = socket.create_connection((self.host, self.port), timeout=self.timeout)
        # O timeout de operação é controlado pelas filas; a leitura pode esperar.
        self.socket.settimeout(None)
        # O fluxo binário fornece readline(), necessário ao delimitador \n.
        self._stream = self.socket.makefile("rb")
        self._running.set()
        # daemon=True permite encerrar o programa mesmo se a thread receptora
        # estiver bloqueada aguardando bytes do servidor.
        self._reader = threading.Thread(target=self._receive_loop, name="gdt-receiver", daemon=True)
        self._reader.start()
        # HELLO é obrigatoriamente a primeira mensagem do protocolo.
        return self.request("HELLO", {"username": username})

    def request(self, message_type: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        """Envia uma requisição e espera apenas a resposta correspondente."""
        if self.socket is None or not self._running.is_set():
            raise ConnectionError("cliente não está conectado")
        # UUID reduz a chance de duas requisições receberem o mesmo ID.
        request_id = uuid.uuid4().hex
        # A operação produz uma única resposta, por isso maxsize=1.
        response_queue: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=1)
        with self._pending_lock:
            self._pending[request_id] = response_queue
        try:
            data = encode_message(make_message(message_type, request_id, payload))
            with self._send_lock:
                # sendall garante o envio de todo o quadro ou informa uma falha.
                self.socket.sendall(data)
            try:
                # A thread _receive_loop colocará a resposta nesta fila.
                response = response_queue.get(timeout=self.timeout)
            except queue.Empty as exc:
                raise TimeoutError("o servidor não respondeu dentro do prazo") from exc
            if response["type"] == "ERROR":
                # Convertemos o erro do protocolo em exceção Python para que a
                # interface possa tratá-lo junto aos demais erros de operação.
                error = response["payload"]
                raise ServerError(error.get("code", "UNKNOWN"), error.get("message", "erro desconhecido"))
            return response
        finally:
            # A entrada não é mais necessária após resposta, erro ou timeout.
            with self._pending_lock:
                self._pending.pop(request_id, None)

    def close(self, graceful: bool = True) -> None:
        """Encerra a sessão; quando possível usa a sequência QUIT/BYE."""
        sock = self.socket
        if sock is None:
            return
        if graceful and self._running.is_set():
            try:
                # QUIT informa ao servidor que não foi uma queda inesperada.
                self.request("QUIT")
            except (ConnectionError, OSError, TimeoutError, ServerError):
                pass
        self._running.clear()
        try:
            # shutdown acorda a thread que possa estar bloqueada em leitura.
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        sock.close()
        if self._reader and self._reader is not threading.current_thread():
            self._reader.join(timeout=1)
        self.socket = None

    def _receive_loop(self) -> None:
        """Recebe mensagens e as distribui entre respostas e eventos."""
        try:
            while self._running.is_set():
                message = read_message(self._stream)
                if message is None:
                    break
                request_id = message["request_id"]
                # EVENT usa ID nulo porque não é resposta a nenhum comando.
                if message["type"] == "EVENT" or request_id is None:
                    self.events.put(message)
                    continue
                with self._pending_lock:
                    destination = self._pending.get(request_id)
                if destination:
                    # Desbloqueia exatamente a chamada request() que criou o ID.
                    destination.put(message)
        except (ConnectionError, OSError, ProtocolError):
            pass
        finally:
            self._running.clear()

    def __enter__(self) -> "TaskClient":
        """Permite usar o cliente em um bloco ``with``."""
        return self

    def __exit__(self, *_: object) -> None:
        """Garante o fechamento ao sair de um bloco ``with``."""
        self.close()


def print_task(task: dict[str, Any]) -> None:
    """Formata uma tarefa para leitura humana no terminal."""
    marker = "✓" if task["completed"] else " "
    description = f" — {task['description']}" if task.get("description") else ""
    print(f"[{marker}] #{task['id']} {task['title']}{description} (por {task['created_by']})")


def print_help() -> None:
    """Mostra os comandos aceitos pela interface textual."""
    print(
        "Comandos:\n"
        "  listar                         lista todas as tarefas\n"
        "  criar \"título\" [descrição]    cria uma tarefa\n"
        "  concluir ID                   marca uma tarefa como concluída\n"
        "  excluir ID                    remove uma tarefa\n"
        "  ping                          testa a conexão\n"
        "  ajuda                         mostra esta ajuda\n"
        "  sair                          encerra o cliente"
    )


def run_shell(client: TaskClient) -> None:
    """Executa o laço interativo que traduz texto em mensagens GDT."""
    print_help()
    while True:
        # Antes de exibir o próximo prompt, mostramos todos os eventos que
        # chegaram enquanto o usuário executava o comando anterior.
        while True:
            try:
                event = client.events.get_nowait()["payload"]
            except queue.Empty:
                break
            print(f"\n[evento] {event['actor']} {event['event']} a tarefa #{event['task']['id']}")
        try:
            # shlex respeita aspas: criar "Título com espaços" descrição.
            parts = shlex.split(input("gdt> "))
        except (EOFError, KeyboardInterrupt):
            print()
            return
        except ValueError as exc:
            print(f"Comando inválido: {exc}")
            continue
        if not parts:
            continue
        command = parts[0].lower()
        try:
            # Aceitamos os nomes em português e alguns equivalentes em inglês.
            if command in {"sair", "quit", "exit"}:
                return
            if command in {"ajuda", "help"}:
                print_help()
            elif command in {"listar", "list"}:
                tasks = client.request("LIST")["payload"]["tasks"]
                if not tasks:
                    print("Nenhuma tarefa cadastrada.")
                for task in tasks:
                    print_task(task)
            elif command in {"criar", "create"} and len(parts) >= 2:
                # O primeiro argumento é o título; os seguintes formam a descrição.
                description = " ".join(parts[2:])
                task = client.request("CREATE", {"title": parts[1], "description": description})[
                    "payload"
                ]["task"]
                print("Tarefa criada:")
                print_task(task)
            elif command in {"concluir", "complete"} and len(parts) == 2:
                task = client.request("COMPLETE", {"task_id": int(parts[1])})["payload"]["task"]
                print("Tarefa concluída:")
                print_task(task)
            elif command in {"excluir", "delete"} and len(parts) == 2:
                task = client.request("DELETE", {"task_id": int(parts[1])})["payload"]["task"]
                print(f"Tarefa #{task['id']} excluída.")
            elif command == "ping" and len(parts) == 1:
                response = client.request("PING")
                print(f"Servidor disponível; horário UTC: {response['payload']['server_time']}")
            else:
                print("Comando ou argumentos inválidos. Digite 'ajuda'.")
        except ValueError:
            # int(parts[1]) gera ValueError quando o ID não é numérico.
            print("O ID deve ser um número inteiro.")
        except (ServerError, ConnectionError, TimeoutError, OSError) as exc:
            print(f"Erro: {exc}")


def parse_args() -> argparse.Namespace:
    """Lê endereço, porta, usuário e timeout passados no terminal."""
    parser = argparse.ArgumentParser(description="Cliente do Gerenciador Distribuído de Tarefas")
    parser.add_argument("--host", default="127.0.0.1", help="endereço do servidor")
    parser.add_argument("--port", type=int, default=5050, help="porta TCP do servidor")
    parser.add_argument("--user", required=True, help="nome do usuário (1 a 30 caracteres)")
    parser.add_argument("--timeout", type=float, default=10.0, help="prazo de resposta em segundos")
    return parser.parse_args()


def main() -> None:
    """Ponto de entrada: conecta, abre a interface e garante o fechamento."""
    args = parse_args()
    client = TaskClient(args.host, args.port, args.timeout)
    try:
        welcome = client.connect(args.user)
        print(f"Conectado como {welcome['payload']['username']} ao servidor GDT/1.0.")
        run_shell(client)
    except (ConnectionError, OSError, TimeoutError, ServerError) as exc:
        raise SystemExit(f"não foi possível usar o servidor: {exc}") from exc
    finally:
        # É executado tanto na saída normal quanto depois de uma exceção.
        client.close()


if __name__ == "__main__":
    # Ao importar TaskClient em um teste, a interface não é iniciada.
    main()

"""Servidor TCP concorrente do Gerenciador Distribuído de Tarefas.

Este processo é a parte central da aplicação: aceita conexões, mantém o quadro
de tarefas, valida comandos do protocolo GDT/1.0 e notifica os clientes. A
biblioteca ``socketserver`` cuida do socket de escuta e cria uma thread para
cada conexão aceita.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import socket
import socketserver
import tempfile
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from protocol import ProtocolError, encode_message, make_message, read_message


LOG = logging.getLogger("gdt.server")


def utc_now() -> str:
    """Retorna o instante UTC em um formato textual sem ambiguidade de fuso."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class TaskStore:
    """Quadro compartilhado por todas as threads de atendimento.

    As operações públicas usam o mesmo bloqueio para impedir que dois clientes
    alterem o dicionário ao mesmo tempo. Quando ``path`` é ``None`` (caso útil
    em testes), as tarefas existem apenas na memória.
    """

    def __init__(self, path: Path | None = None) -> None:
        self.path = path
        # RLock permite que uma operação protegida chame _persist(), que
        # trabalha com o mesmo estado, sem provocar um deadlock na thread.
        self._lock = threading.RLock()
        self._tasks: dict[int, dict[str, Any]] = {}
        self._next_id = 1
        if path:
            self._load()

    def _load(self) -> None:
        """Recupera as tarefas deixadas por uma execução anterior."""
        if self.path is None or not self.path.exists():
            return
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            tasks = data.get("tasks", [])
            if not isinstance(tasks, list):
                raise ValueError("'tasks' deve ser uma lista")
            # O dicionário indexado pelo ID torna buscas, conclusões e
            # exclusões mais simples do que percorrer uma lista inteira.
            self._tasks = {int(task["id"]): task for task in tasks}
            self._next_id = max(self._tasks, default=0) + 1
        except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
            raise RuntimeError(f"não foi possível carregar {self.path}: {exc}") from exc

    def _persist(self) -> None:
        """Grava uma fotografia do quadro sem deixar arquivo pela metade."""
        if self.path is None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        data = {"version": 1, "tasks": list(self._tasks.values())}
        temporary_name: str | None = None
        try:
            # Primeiro gravamos e sincronizamos um arquivo temporário. Somente
            # depois de ele estar completo substituímos o arquivo oficial.
            with tempfile.NamedTemporaryFile(
                "w",
                encoding="utf-8",
                dir=self.path.parent,
                prefix=f".{self.path.name}.",
                suffix=".tmp",
                delete=False,
            ) as temporary:
                json.dump(data, temporary, ensure_ascii=False, indent=2)
                temporary.flush()
                os.fsync(temporary.fileno())
                temporary_name = temporary.name
            # os.replace é atômico no mesmo sistema de arquivos: leitores
            # enxergam a versão antiga ou a nova, nunca uma versão incompleta.
            os.replace(temporary_name, self.path)
        finally:
            if temporary_name and os.path.exists(temporary_name):
                os.unlink(temporary_name)

    def list_tasks(self) -> list[dict[str, Any]]:
        """Devolve cópias das tarefas ordenadas pelo identificador."""
        with self._lock:
            # As cópias evitam que outra parte altere o estado sem usar o lock.
            return [dict(task) for task in sorted(self._tasks.values(), key=lambda t: t["id"])]

    def create(self, title: str, description: str, actor: str) -> dict[str, Any]:
        """Cria, persiste e devolve uma nova tarefa."""
        with self._lock:
            task_id = self._next_id
            self._next_id += 1
            task = {
                "id": task_id,
                "title": title,
                "description": description,
                "completed": False,
                "created_by": actor,
                "created_at": utc_now(),
                "completed_at": None,
            }
            self._tasks[task_id] = task
            self._persist()
            return dict(task)

    def complete(self, task_id: int) -> dict[str, Any] | None:
        """Marca a tarefa como concluída ou retorna ``None`` se ela não existir."""
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                return None
            task["completed"] = True
            task["completed_at"] = utc_now()
            self._persist()
            return dict(task)

    def delete(self, task_id: int) -> dict[str, Any] | None:
        """Remove a tarefa e devolve seus dados para compor a resposta."""
        with self._lock:
            task = self._tasks.pop(task_id, None)
            if task is not None:
                self._persist()
                return dict(task)
            return None


class TaskRequestHandler(socketserver.BaseRequestHandler):
    """Atende uma conexão TCP e aplica a máquina de estados do protocolo.

    Uma instância desta classe pertence a um único cliente. Enquanto
    ``username`` é ``None``, a conexão está no estado NÃO IDENTIFICADO. Após
    um HELLO válido, entra no estado IDENTIFICADO e aceita os demais comandos.
    """

    server: "DistributedTaskServer"

    def setup(self) -> None:
        """Prepara os recursos da conexão antes de entrar em ``handle``."""
        self.username: str | None = None
        # EVENT e resposta podem ser enviados por threads diferentes. Este
        # lock impede que os bytes das duas mensagens se misturem no socket.
        self._send_lock = threading.Lock()
        # makefile fornece readline(), usado pelo enquadramento terminado em \n.
        self._stream = self.request.makefile("rb")
        self.request.settimeout(self.server.client_timeout)
        LOG.info("conexão aberta por %s:%s", *self.client_address)

    def handle(self) -> None:
        """Lê e despacha mensagens até o encerramento da conexão."""
        while True:
            try:
                message = read_message(self._stream)
            except socket.timeout:
                # Conexões abandonadas não devem ocupar uma thread para sempre.
                self.send_error(None, "TIMEOUT", "conexão encerrada por inatividade")
                return
            except ProtocolError as exc:
                # Um quadro estruturalmente inválido pode dessincronizar o
                # fluxo; informamos o erro e encerramos por segurança.
                self.send_error(None, "BAD_MESSAGE", str(exc))
                return
            except (ConnectionError, OSError):
                return

            if message is None:
                # A outra ponta fechou normalmente o fluxo TCP.
                return

            request_id = message["request_id"]
            if request_id is None:
                self.send_error(None, "INVALID_REQUEST_ID", "requisições exigem request_id")
                continue

            message_type = message["type"].upper()
            # Primeira transição da máquina de estados: antes do HELLO, nenhum
            # comando de tarefa pode ser executado.
            if self.username is None:
                if message_type != "HELLO":
                    self.send_error(request_id, "NOT_IDENTIFIED", "envie HELLO primeiro")
                    continue
                self._handle_hello(message)
                continue

            # Despacho dos comandos permitidos no estado IDENTIFICADO.
            if message_type == "LIST":
                self.send_message(
                    make_message("TASK_LIST", request_id, {"tasks": self.server.store.list_tasks()})
                )
            elif message_type == "CREATE":
                self._handle_create(message)
            elif message_type == "COMPLETE":
                self._handle_complete(message)
            elif message_type == "DELETE":
                self._handle_delete(message)
            elif message_type == "PING":
                self.send_message(make_message("PONG", request_id, {"server_time": utc_now()}))
            elif message_type == "QUIT":
                self.send_message(make_message("BYE", request_id, {"message": "até logo"}))
                # O retorno faz socketserver chamar finish() e fechar o socket.
                return
            elif message_type == "HELLO":
                self.send_error(request_id, "ALREADY_IDENTIFIED", "HELLO já foi processado")
            else:
                self.send_error(request_id, "UNKNOWN_TYPE", f"tipo desconhecido: {message_type}")

    def finish(self) -> None:
        """Remove o cliente e libera recursos, inclusive em falhas de rede."""
        self.server.unregister(self)
        try:
            self._stream.close()
        except OSError:
            pass
        LOG.info("conexão encerrada de %s:%s", *self.client_address)

    def _handle_hello(self, message: dict[str, Any]) -> None:
        """Valida a identificação e muda a conexão para IDENTIFICADO."""
        username = message["payload"].get("username")
        if not isinstance(username, str) or not (1 <= len(username.strip()) <= 30):
            self.send_error(
                message["request_id"], "INVALID_USERNAME", "username deve ter de 1 a 30 caracteres"
            )
            return
        self.username = username.strip()
        # Somente clientes identificados entram na lista que recebe EVENTs.
        self.server.register(self)
        self.send_message(
            make_message(
                "WELCOME",
                message["request_id"],
                {
                    "username": self.username,
                    "server_time": utc_now(),
                    "capabilities": ["LIST", "CREATE", "COMPLETE", "DELETE", "PING", "QUIT"],
                },
            )
        )

    def _handle_create(self, message: dict[str, Any]) -> None:
        """Valida os campos de CREATE e registra a nova tarefa."""
        title = message["payload"].get("title")
        description = message["payload"].get("description", "")
        if not isinstance(title, str) or not (1 <= len(title.strip()) <= 100):
            self.send_error(message["request_id"], "INVALID_TITLE", "title deve ter de 1 a 100 caracteres")
            return
        if not isinstance(description, str) or len(description) > 500:
            self.send_error(
                message["request_id"], "INVALID_DESCRIPTION", "description deve ter até 500 caracteres"
            )
            return
        task = self.server.store.create(title.strip(), description.strip(), self.username or "")
        # Primeiro confirmamos ao solicitante; depois avisamos todos os clientes.
        self.send_message(make_message("TASK_CREATED", message["request_id"], {"task": task}))
        self.server.broadcast("created", task, self.username or "")

    def _handle_complete(self, message: dict[str, Any]) -> None:
        """Processa COMPLETE e difunde a alteração aos clientes."""
        task_id = self._valid_task_id(message)
        if task_id is None:
            return
        task = self.server.store.complete(task_id)
        if task is None:
            self.send_error(message["request_id"], "NOT_FOUND", f"tarefa {task_id} não existe")
            return
        self.send_message(make_message("TASK_UPDATED", message["request_id"], {"task": task}))
        self.server.broadcast("completed", task, self.username or "")

    def _handle_delete(self, message: dict[str, Any]) -> None:
        """Processa DELETE e difunde a alteração aos clientes."""
        task_id = self._valid_task_id(message)
        if task_id is None:
            return
        task = self.server.store.delete(task_id)
        if task is None:
            self.send_error(message["request_id"], "NOT_FOUND", f"tarefa {task_id} não existe")
            return
        self.send_message(make_message("TASK_DELETED", message["request_id"], {"task": task}))
        self.server.broadcast("deleted", task, self.username or "")

    def _valid_task_id(self, message: dict[str, Any]) -> int | None:
        """Extrai um ID positivo ou envia o erro definido pelo protocolo."""
        task_id = message["payload"].get("task_id")
        # bool é uma subclasse de int no Python; a checagem explícita impede
        # que true seja interpretado como o identificador numérico 1.
        if not isinstance(task_id, int) or isinstance(task_id, bool) or task_id <= 0:
            self.send_error(message["request_id"], "INVALID_TASK_ID", "task_id deve ser inteiro positivo")
            return None
        return task_id

    def send_message(self, message: dict[str, Any]) -> None:
        """Codifica e envia todos os bytes de uma mensagem pelo TCP."""
        data = encode_message(message)
        with self._send_lock:
            # sendall continua enviando até concluir ou ocorrer uma falha.
            self.request.sendall(data)

    def send_error(self, request_id: str | None, code: str, text: str) -> None:
        """Monta uma resposta ERROR; ignora falha se o cliente já desconectou."""
        try:
            self.send_message(make_message("ERROR", request_id, {"code": code, "message": text}))
        except (ConnectionError, OSError):
            pass


class DistributedTaskServer(socketserver.ThreadingTCPServer):
    """Socket de escuta e recursos compartilhados por todos os clientes."""

    # Permite reiniciar rapidamente o servidor na mesma porta após encerrá-lo.
    allow_reuse_address = True
    # Threads de clientes não impedem o processo de terminar.
    daemon_threads = True

    def __init__(
        self,
        address: tuple[str, int],
        data_file: Path | None,
        client_timeout: float = 300.0,
    ) -> None:
        self.store = TaskStore(data_file)
        self.client_timeout = client_timeout
        # O conjunto contém somente handlers que concluíram o HELLO.
        self._clients: set[TaskRequestHandler] = set()
        self._clients_lock = threading.Lock()
        super().__init__(address, TaskRequestHandler)

    def register(self, handler: TaskRequestHandler) -> None:
        """Inclui um cliente identificado na lista de notificações."""
        with self._clients_lock:
            self._clients.add(handler)

    def unregister(self, handler: TaskRequestHandler) -> None:
        """Remove uma conexão; discard não falha se ela já tiver saído."""
        with self._clients_lock:
            self._clients.discard(handler)

    def broadcast(self, event: str, task: dict[str, Any], actor: str) -> None:
        """Envia um EVENT assíncrono a todos os clientes identificados."""
        message = make_message(
            "EVENT", None, {"event": event, "task": task, "actor": actor, "occurred_at": utc_now()}
        )
        with self._clients_lock:
            # Iteramos sobre uma fotografia para não segurar o lock durante E/S.
            clients = list(self._clients)
        for client in clients:
            try:
                client.send_message(message)
            except (ConnectionError, OSError):
                self.unregister(client)


def parse_args() -> argparse.Namespace:
    """Lê as opções fornecidas na linha de comando do servidor."""
    parser = argparse.ArgumentParser(description="Servidor do Gerenciador Distribuído de Tarefas")
    parser.add_argument("--host", default="0.0.0.0", help="interface de escuta (padrão: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=5050, help="porta TCP (padrão: 5050)")
    parser.add_argument(
        "--data-file", type=Path, default=Path("data/tasks.json"), help="arquivo JSON de persistência"
    )
    parser.add_argument("--timeout", type=float, default=300.0, help="inatividade máxima por cliente em segundos")
    parser.add_argument("--verbose", action="store_true", help="ativa logs detalhados")
    return parser.parse_args()


def main() -> None:
    """Configura logs, abre o socket e mantém o servidor em execução."""
    args = parse_args()
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    try:
        with DistributedTaskServer((args.host, args.port), args.data_file, args.timeout) as server:
            host, port = server.server_address
            LOG.info("servidor GDT/1.0 ouvindo em %s:%s", host, port)
            # Loop bloqueante: aceita conexões até Ctrl+C ou erro do sistema.
            server.serve_forever()
    except KeyboardInterrupt:
        LOG.info("servidor interrompido")
    except (OSError, RuntimeError) as exc:
        raise SystemExit(f"erro ao iniciar servidor: {exc}") from exc


if __name__ == "__main__":
    # Esta condição permite importar as classes nos testes sem iniciar o servidor.
    main()

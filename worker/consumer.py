import pika
import os
import time
import json

RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
NOME_FILA = 'minha_fila'

def callback(ch, method, properties, body):
    """
    Função chamada quando uma mensagem é recebida.
    """
    mensagem_json = body.decode('utf-8')
    
    try:
        mensagem_dict = json.loads(mensagem_json)
        print(f"\n[CONSUMIDOR] Mensagem Recebida:")
        print(f"  > Nome: {mensagem_dict.get('nome')}")
        print(f"  > Texto: {mensagem_dict.get('texto')}")
    except json.JSONDecodeError:
        print(f"\n[CONSUMIDOR] Recebida mensagem em formato não-JSON: {mensagem_json}")

    ch.basic_ack(delivery_tag=method.delivery_tag)

def iniciar_consumidor():
    """
    Tenta se conectar ao RabbitMQ e inicia o consumo.
    Inclui lógica de retentativa.
    """
    tentativas = 0
    max_tentativas = 10
    
    while tentativas < max_tentativas:
        try:
            connection = pika.BlockingConnection(
                pika.ConnectionParameters(host=RABBITMQ_HOST)
            )
            channel = connection.channel()

            channel.queue_declare(queue=NOME_FILA)

            channel.basic_consume(
                queue=NOME_FILA,
                on_message_callback=callback
            )

            print('\n[CONSUMIDOR] Aguardando mensagens. Para sair pressione CTRL+C')
            channel.start_consuming()

        except pika.exceptions.AMQPConnectionError as exc:
            print(f"Erro de conexão com RabbitMQ: {exc}")
            tentativas += 1
            delay = 5
            print(f"Tentando novamente em {delay} segundos... (Tentativa {tentativas}/{max_tentativas})")
            time.sleep(delay)
        
        except KeyboardInterrupt:
            print("\n[CONSUMIDOR] Consumo interrompido.")
            if 'connection' in locals() and connection.is_open:
                connection.close()
            break
            
    if tentativas == max_tentativas:
        print(f"[CONSUMIDOR] Falha ao conectar ao RabbitMQ após {max_tentativas} tentativas.")

if __name__ == '__main__':
    iniciar_consumidor()
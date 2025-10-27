import pika
import json
import os
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel


RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
NOME_FILA = 'minha_fila'

app = FastAPI(
    title="API de Envio de Mensagens",
    description="Uma API para enviar mensagens ao RabbitMQ",
    version="1.0.0"
)

class Mensagem(BaseModel):
    nome: str
    texto: str

def enviar_para_fila(mensagem: Mensagem):
    """
    Função para conectar ao RabbitMQ e publicar a mensagem.
    """
    try:
   
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=RABBITMQ_HOST)
        )
        channel = connection.channel()

 
        channel.queue_declare(queue=NOME_FILA)

    
        body_json = mensagem.model_dump_json()

        channel.basic_publish(
            exchange='',
            routing_key=NOME_FILA,
            body=body_json
        )

        print(f" [API] Mensagem enviada para a fila: {body_json}")
        connection.close()
        
    except pika.exceptions.AMQPConnectionError as exc:
        print(f"Erro ao conectar ou enviar ao RabbitMQ: {exc}")

        raise HTTPException(
            status_code=503, 
            detail="Serviço de mensageria indisponível no momento."
        )

@app.post("/enviar", status_code=202)
def enviar_mensagem(mensagem: Mensagem):
    """
    Recebe um JSON com 'nome' e 'texto' e envia para a fila.
    """
    enviar_para_fila(mensagem)
    return {"status": "ok", "mensagem_enviada": mensagem}

@app.get("/")
def health_check():
    return {"status": "API está no ar!"}
class PublishNotConfirmed(Exception):
    """The broker did not confirm a persistent publish."""

    def __init__(self, routing_key: str) -> None:
        self.routing_key = routing_key
        super().__init__(f"RabbitMQ did not confirm publish to {routing_key}")


class UnsupportedRoutingKey(Exception):
    """The relay asked for a route this topology does not publish."""

    def __init__(self, routing_key: str) -> None:
        self.routing_key = routing_key
        super().__init__(f"unsupported routing key: {routing_key}")

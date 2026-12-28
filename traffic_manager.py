class TrafficManager:
    def __init__(self):
        self.reserved_nodes = {}
        self.reserved_edges = {}

    def reserve_node(self, robot_id, node):
        self.reserved_nodes[node] = robot_id

    def request_move(self, robot_id, start, end):
        edge = frozenset((start, end))
        if end in self.reserved_nodes or edge in self.reserved_edges:
            return False

        self.reserve_node(robot_id, end)
        self.reserved_edges[edge] = robot_id
        return True

    def complete_move(self, robot_id, start, end):
        edge = frozenset((start, end))
        if self.reserved_nodes.get(start) == robot_id:
            del self.reserved_nodes[start]
        if self.reserved_edges.get(edge) == robot_id:
            del self.reserved_edges[edge]

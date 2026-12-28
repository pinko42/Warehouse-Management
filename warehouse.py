import networkx as nx


def create_warehouse(rows=6, cols=10, spacing=5, *, chargers=True):
    graph = nx.Graph()

    for row in range(rows):
        for col in range(cols):
            node_id = f"N{row}_{col}"
            graph.add_node(node_id, pos=(col * spacing, row * spacing))

            if col > 0:
                graph.add_edge(node_id, f"N{row}_{col - 1}", weight=spacing)

            if row > 0:
                graph.add_edge(node_id, f"N{row - 1}_{col}", weight=spacing)

    stations = set()
    if chargers:
        for row in sorted({rows // 4, 3 * rows // 4}):
            for col, side, dx in [(0, "L", -3), (cols - 1, "R", 3)]:
                name = f"Dock{side}{row}"
                stations.add(name)
                graph.add_node(name, pos=(col * spacing + dx, row * spacing), charger=True)
                graph.add_edge(name, f"N{row}_{col}", weight=abs(dx))
        distances = nx.multi_source_dijkstra_path_length(graph, stations, weight="weight")
        nx.set_node_attributes(graph, distances, "charger_distance")
    graph.graph["stations"] = frozenset(stations)
    return graph

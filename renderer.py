import pygame

from robot import RobotState


ROBOT_COLORS = {
    RobotState.IDLE: (120, 120, 120),
    RobotState.MOVING: (50, 220, 100),
    RobotState.WAITING: (255, 180, 0),
    RobotState.COMPLETED: (255, 255, 255),
}


class Renderer:
    def __init__(self, graph, robots, fleet):
        pygame.init()

        self.graph = graph
        self.robots = robots
        self.screen = pygame.display.set_mode((1200, 800))
        self.clock = pygame.time.Clock()
        self.font = pygame.font.Font(None, 18)

        self.fleet = fleet
        pygame.display.set_caption("Warehouse Simulator")

    def to_screen(self, pos):
        x, y = pos
        return (100 + x * 22, 100 + y * 22)

    def draw(self):
        self.screen.fill((25, 30, 40))

        summary = self.font.render(
            f"{len(self.robots)} robots · {self.graph.number_of_nodes()} nodes",
            True,
            (255, 255, 255),
        )
        self.screen.blit(summary, (100, 30))

        for index, (state, color) in enumerate(ROBOT_COLORS.items()):
            x = 360 + index * 90
            pygame.draw.circle(self.screen, color, (x, 36), 5)
            label = self.font.render(state.value.title(), True, (255, 255, 255))
            self.screen.blit(label, label.get_rect(midleft=(x + 12, 36)))

        # Draw edges
        for start, end in self.graph.edges:
            p1 = self.to_screen(self.graph.nodes[start]["pos"])
            p2 = self.to_screen(self.graph.nodes[end]["pos"])

            pygame.draw.line(self.screen, (120, 130, 140), p1, p2, 3)

        # Draw nodes
        for _, data in self.graph.nodes(data=True):
            pos = self.to_screen(data["pos"])
            if data.get("charger"):
                x, y = pos
                pygame.draw.rect(self.screen, (40, 210, 190), (x-14, y-14, 28, 28), 3)
                label = self.font.render("DOCK", True, (40, 210, 190))
                self.screen.blit(label, label.get_rect(center=(x, y+28)))
            else:
                pygame.draw.circle(self.screen, (50, 130, 230), pos, 10)

        for robot in self.robots:
            pos = self.to_screen(robot.position)

            pygame.draw.circle(
                self.screen, ROBOT_COLORS[robot.state], pos, 8
            )

            battery = robot.battery
            color = (255, 180, 80) if battery.percent <= battery.model.low_pct else (255, 255, 255)
            if battery.charging:
                color = (40, 240, 190)
                tag = self.font.render("Charging", True, color)
                self.screen.blit(tag, tag.get_rect(midbottom=(pos[0], pos[1] - 29)))
            label = self.font.render(f"{robot.robot_id} {battery.percent:.0f}%", True, color)

            self.screen.blit(
                label, label.get_rect(midbottom=(pos[0], pos[1] - 12))
            )

        pygame.display.flip()

    def run(self):
        running = True

        while running:
            dt = self.clock.tick(60) / 1000

            for event in pygame.event.get():
                if event.type == pygame.QUIT:
                    running = False

            for robot in self.robots:
                robot.update(dt)

            self.fleet.update()
            self.draw()

            

        pygame.quit()

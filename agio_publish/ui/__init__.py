from PySide6.QtCore import Qt
from PySide6.QtWidgets import QDialog, QLabel, QVBoxLayout

from agio.core.entities.task import ATask
from agio.tools import qt


def show_dialog(scene_file: str = None, selected_instances: tuple[str]=None, task_id: str = None) -> None:
    task = None
    if task_id:
        task = ATask(task_id)
    if not task:
        raise Exception("No task specified")
    with qt.main_app():
        # TODO use scene_file
        dialog = QDialog()
        dialog.setWindowTitle("agio Publish Dialog")
        ly = QVBoxLayout(dialog)
        ly.addWidget(QLabel("Coming Soon...", alignment=Qt.AlignCenter))
        ly.addWidget(QLabel(f'Task: {task}', alignment=Qt.AlignCenter))
        dialog.resize(400, 200)
        qt.center_on_screen(dialog)
        dialog.show()
        dialog.activateWindow()

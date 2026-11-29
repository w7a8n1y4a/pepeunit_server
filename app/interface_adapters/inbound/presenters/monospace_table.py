class MonospaceTable:
    @staticmethod
    def wrap_text(text: str, max_len: int | None) -> list[str]:
        if max_len is None:
            return [text]
        if len(text) <= max_len:
            return [text]

        lines = []
        current_line = []
        current_length = 0

        for word in text.split(" "):
            word_length = len(word)
            if current_length + word_length <= max_len:
                current_line.append(word)
                current_length += word_length + 1
            else:
                if current_line:
                    lines.append(" ".join(current_line))
                if word_length > max_len:
                    lines.extend(
                        [
                            word[i : i + max_len]
                            for i in range(0, len(word), max_len)
                        ]
                    )
                    current_line = []
                    current_length = 0
                else:
                    current_line = [word]
                    current_length = word_length + 1

        if current_line:
            lines.append(" ".join(current_line))

        return lines

    @staticmethod
    def normalize_lengths(
        num_columns: int, lengths: list[int | None] | None
    ) -> list[int | None]:
        if lengths is None:
            return [None] * num_columns
        return lengths[:num_columns] + [None] * (num_columns - len(lengths))

    @staticmethod
    def stringify_data(data: list[list[object]]) -> list[list[str]]:
        return [
            [str(item) if item is not None else "-" for item in row]
            for row in data
        ]

    @classmethod
    def wrap_row(
        cls, row: list[str], lengths: list[int | None]
    ) -> list[list[str]]:
        return [
            cls.wrap_text(cell, max_len)
            for cell, max_len in zip(row, lengths, strict=False)
        ]

    @staticmethod
    def compute_column_widths(
        wrapped_data: list[list[list[str]]], lengths: list[int | None]
    ) -> list[int]:
        num_columns = len(lengths)
        widths = []
        for col_idx in range(num_columns):
            actual_max = max(
                len(line) for row in wrapped_data for line in row[col_idx]
            )
            if lengths[col_idx] is not None:
                widths.append(min(lengths[col_idx], actual_max))
            else:
                widths.append(actual_max)
        return widths

    @staticmethod
    def make_horizontal_line(column_widths: list[int]) -> str:
        return (
            "+"
            + "+".join("-" * (width + 2) for width in column_widths)
            + "+\n"
        )

    @staticmethod
    def make_row_lines(
        row: list[list[str]], column_widths: list[int], max_lines: int
    ) -> list[str]:
        result = []
        for line_idx in range(max_lines):
            row_line = "|"
            for cell, width in zip(row, column_widths, strict=False):
                if line_idx < len(cell):
                    line = cell[line_idx][:width]
                    row_line += f" {line.ljust(width)} |"
                else:
                    row_line += f" {''.ljust(width)} |"
            result.append(row_line + "\n")
        return result

    @classmethod
    def render(
        cls,
        data: list[list[object]],
        title: str | None = None,
        lengths: list[int | None] | None = None,
    ) -> str:
        if not data:
            return ""

        num_columns = len(data[0])
        lengths = cls.normalize_lengths(num_columns, lengths)
        str_data = cls.stringify_data(data)

        wrapped_data = [cls.wrap_row(row, lengths) for row in str_data]
        max_lines_per_row = [
            max(len(cell) for cell in row) for row in wrapped_data
        ]
        column_widths = cls.compute_column_widths(wrapped_data, lengths)
        horizontal_line = cls.make_horizontal_line(column_widths)

        result = [horizontal_line]

        if title:
            total_width = sum(column_widths) + 3 * len(column_widths) - 1
            result.append("|" + title.center(total_width) + "|\n")
            result.append(horizontal_line)

        for row, max_lines in zip(
            wrapped_data, max_lines_per_row, strict=False
        ):
            result.extend(cls.make_row_lines(row, column_widths, max_lines))
            result.append(horizontal_line)

        return "".join(result)

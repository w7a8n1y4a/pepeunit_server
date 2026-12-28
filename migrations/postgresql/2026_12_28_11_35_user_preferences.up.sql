ALTER TABLE users
    ADD COLUMN language text CHECK (language IN ('ru', 'en')),
    ADD COLUMN time_zone smallint CHECK (time_zone IN (
        -660, -600, -570, -540, -480, -420, -360, -300, -240, -210, -180, -120, -60,
        0, 60, 120, 180, 210, 240, 270, 300, 330, 345, 360, 390, 420, 480, 540, 570,
        600, 630, 660, 720, 765, 780, 840
    ));

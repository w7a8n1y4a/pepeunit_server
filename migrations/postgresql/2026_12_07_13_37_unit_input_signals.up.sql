CREATE TABLE public.unit_input_signals (
    uuid uuid PRIMARY KEY,
    input_uuid uuid NOT NULL REFERENCES public.units_io(uuid) ON DELETE CASCADE,
    user_uuid uuid NOT NULL REFERENCES public.users(uuid) ON DELETE CASCADE,
    name text NOT NULL CHECK (btrim(name) <> ''),
    payload text NOT NULL
);

CREATE INDEX unit_input_signals_input_user_idx ON public.unit_input_signals (input_uuid, user_uuid);
CREATE INDEX unit_input_signals_user_idx ON public.unit_input_signals (user_uuid);

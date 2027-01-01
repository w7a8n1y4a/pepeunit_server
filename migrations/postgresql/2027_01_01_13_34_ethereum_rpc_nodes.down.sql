ALTER TABLE instance_settings
    ALTER COLUMN pu_billing_eth_rpc_urls SET DEFAULT ARRAY[
        'https://ethereum-rpc.publicnode.com',
        'https://eth.drpc.org',
        'https://eth.llamarpc.com',
        'https://eth.api.onfinality.io/public',
        'https://eth-mainnet.g.alchemy.com/public',
        'https://mainnet.gateway.tenderly.co',
        'https://public.1rpc.io/eth',
        'https://ethereum.public.blockpi.network/v1/rpc/public',
        'https://endpoints.omniatech.io/v1/eth/mainnet/public',
        'https://ethereum.rpc.subquery.network/public'
    ];

UPDATE instance_settings
    SET pu_billing_eth_rpc_urls = DEFAULT
    WHERE pu_billing_eth_rpc_urls = ARRAY[
        'https://ethereum-rpc.publicnode.com',
        'https://eth-mainnet.g.alchemy.com/public',
        'https://eth.drpc.org',
        'https://rpc.flashbots.net'
    ];

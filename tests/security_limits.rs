//! Decompression bomb and `max_decoded_size` security limit tests across all 6 codecs.

#![cfg(all(
    feature = "flate",
    feature = "gzip",
    feature = "lz4",
    feature = "s2",
    feature = "snappy",
    feature = "zstd"
))]

use rediscache::CompressionError;
use rediscache::compression::{
    CompressionCodec, FlateCodec, GzipCodec, Lz4Codec, S2Codec, SnappyCodec, ZstdCodec,
};

#[test]
fn all_six_codecs_reject_decompression_bomb() {
    let bomb_plain = vec![0u8; 2 * 1024 * 1024]; // 2 MiB of zeros (highly compressible)
    let limit = 1024usize;

    let codecs: Vec<(Box<dyn CompressionCodec>, Box<dyn CompressionCodec>)> = vec![
        (
            Box::new(FlateCodec::default()),
            Box::new(FlateCodec::default().with_max_decoded_size(limit)),
        ),
        (
            Box::new(GzipCodec::default()),
            Box::new(GzipCodec::default().with_max_decoded_size(limit)),
        ),
        (
            Box::new(Lz4Codec::default()),
            Box::new(Lz4Codec::default().with_max_decoded_size(limit)),
        ),
        (
            Box::new(S2Codec::default()),
            Box::new(S2Codec::default().with_max_decoded_size(limit)),
        ),
        (
            Box::new(SnappyCodec::default()),
            Box::new(SnappyCodec::default().with_max_decoded_size(limit)),
        ),
        (
            Box::new(ZstdCodec::default()),
            Box::new(ZstdCodec::default().with_max_decoded_size(limit)),
        ),
    ];

    for (encoder, limited_decoder) in codecs {
        let compressed = encoder
            .compress(&bomb_plain)
            .expect("bomb compression should succeed");

        let err = limited_decoder
            .decompress(&compressed)
            .expect_err("must reject bomb exceeding max_decoded_size");

        assert!(
            matches!(
                err,
                CompressionError::MaxDecodedSizeExceeded {
                    codec,
                    limit: err_limit
                } if codec == limited_decoder.name() && err_limit == limit
            ),
            "unexpected error for codec '{}': {err:?}",
            limited_decoder.name()
        );
    }
}

#[test]
fn exact_limit_boundary_is_allowed_and_plus_one_is_rejected() {
    let limit = 1024usize;
    let exact = vec![0x5Au8; limit];
    let over = vec![0x5Au8; limit + 1];

    let codecs: Vec<Box<dyn CompressionCodec>> = vec![
        Box::new(FlateCodec::default().with_max_decoded_size(limit)),
        Box::new(GzipCodec::default().with_max_decoded_size(limit)),
        Box::new(Lz4Codec::default().with_max_decoded_size(limit)),
        Box::new(S2Codec::default().with_max_decoded_size(limit)),
        Box::new(SnappyCodec::default().with_max_decoded_size(limit)),
        Box::new(ZstdCodec::default().with_max_decoded_size(limit)),
    ];

    for codec in codecs {
        let c_exact = codec.compress(&exact).unwrap();
        let d_exact = codec
            .decompress(&c_exact)
            .expect("payload of exact limit bytes should succeed");
        assert_eq!(d_exact, exact, "codec '{}'", codec.name());

        let c_over = codec.compress(&over).unwrap();
        let err = codec
            .decompress(&c_over)
            .expect_err("payload of limit + 1 bytes must fail");
        assert!(
            matches!(err, CompressionError::MaxDecodedSizeExceeded { .. }),
            "codec '{}' unexpected err: {err:?}",
            codec.name()
        );
    }
}

#[test]
fn unlimited_decoded_size_opt_out_allows_large_payload() {
    let large = vec![0u8; 2 * 1024 * 1024];
    let codec = ZstdCodec::default().with_unlimited_decoded_size();
    let compressed = codec.compress(&large).unwrap();
    let decompressed = codec.decompress(&compressed).unwrap();
    assert_eq!(decompressed.len(), large.len());
}

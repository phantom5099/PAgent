use crate::{
    TranscriptionError, ValidatedAudio,
    audio::{AudioFormat, MAX_AUDIO_BYTES},
};

#[test]
fn validated_audio_sniffs_supported_magic_headers_and_rejects_invalid_or_oversized() {
    assert!(matches!(
        ValidatedAudio::from_bytes(Vec::new()),
        Err(TranscriptionError::InvalidInput { .. })
    ));
    assert!(matches!(
        ValidatedAudio::from_bytes(b"not an audio file".to_vec()),
        Err(TranscriptionError::UnsupportedFormat)
    ));

    let mut wav = b"RIFF\x24\x00\x00\x00WAVEfmt ".to_vec();
    let v_wav = ValidatedAudio::from_bytes(wav.clone()).unwrap();
    assert_eq!(v_wav.format(), AudioFormat::Wav);

    let v_mp3 = ValidatedAudio::from_bytes(b"ID3\x03\x00\x00".to_vec()).unwrap();
    assert_eq!(v_mp3.format(), AudioFormat::Mp3);

    let v_ogg = ValidatedAudio::from_bytes(b"OggS\x00\x02".to_vec()).unwrap();
    assert_eq!(v_ogg.format(), AudioFormat::Ogg);

    let v_flac = ValidatedAudio::from_bytes(b"fLaC\x00\x00".to_vec()).unwrap();
    assert_eq!(v_flac.format(), AudioFormat::Flac);

    let v_mp4 = ValidatedAudio::from_bytes(b"\x00\x00\x00\x18ftypM4A ".to_vec()).unwrap();
    assert_eq!(v_mp4.format(), AudioFormat::Mp4);
    // 非音频 ISO-BMFF 品牌（如 HEIC 图片）必须被拒绝
    assert!(matches!(
        ValidatedAudio::from_bytes(b"\x00\x00\x00\x18ftypheic".to_vec()),
        Err(TranscriptionError::UnsupportedFormat)
    ));

    let v_webm = ValidatedAudio::from_bytes(vec![0x1A, 0x45, 0xDF, 0xA3, 0x01]).unwrap();
    assert_eq!(v_webm.format(), AudioFormat::Webm);

    wav.resize(MAX_AUDIO_BYTES + 1, 0);
    assert!(matches!(
        ValidatedAudio::from_bytes(wav),
        Err(TranscriptionError::PayloadTooLarge { .. })
    ));
}

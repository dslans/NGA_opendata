import React, { useState, useEffect, useRef } from 'react';
import { useNavigate } from 'react-router-dom';
import styled from 'styled-components';
import axios from 'axios';
import { motion, AnimatePresence } from 'framer-motion';
import { ThumbsUp, ThumbsDown, Info, RefreshCw, Heart } from 'lucide-react';

const Container = styled.div`
  min-height: 100vh;
  background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
  padding: ${props => props.theme.spacing.md};
  display: flex;
  flex-direction: column;
  align-items: center;
`;

const Header = styled.div`
  width: 100%;
  max-width: 600px;
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: ${props => props.theme.spacing.xl};
  color: white;
`;

const Title = styled.h1`
  font-size: 2rem;
  font-weight: 700;
`;

const SavedCount = styled.div`
  background: rgba(255, 255, 255, 0.2);
  padding: ${props => props.theme.spacing.sm} ${props => props.theme.spacing.md};
  border-radius: ${props => props.theme.borderRadius.full};
  cursor: pointer;
  transition: all 0.3s ease;
  
  &:hover {
    background: rgba(255, 255, 255, 0.3);
    transform: scale(1.05);
  }
`;

const CardContainer = styled.div`
  position: relative;
  width: 100%;
  max-width: 400px;
  height: 600px;
  margin-bottom: ${props => props.theme.spacing.xl};
`;

const Card = styled(motion.div)`
  position: absolute;
  width: 100%;
  height: 100%;
  background: white;
  border-radius: ${props => props.theme.borderRadius.xl};
  box-shadow: 0 20px 60px rgba(0, 0, 0, 0.3);
  overflow: hidden;
`;

const ArtworkImage = styled.div`
  width: 100%;
  height: 70%;
  background-image: url(${props => props.src});
  background-size: cover;
  background-position: center;
  position: relative;
`;

const GradientOverlay = styled.div`
  position: absolute;
  bottom: 0;
  left: 0;
  right: 0;
  height: 150px;
  background: linear-gradient(to bottom, transparent, rgba(0, 0, 0, 0.7));
`;

const CardInfo = styled.div`
  position: absolute;
  bottom: 0;
  left: 0;
  right: 0;
  padding: ${props => props.theme.spacing.lg};
  color: white;
  z-index: 1;
`;

const ArtworkTitle = styled.h2`
  font-size: 1.5rem;
  font-weight: 700;
  margin-bottom: ${props => props.theme.spacing.xs};
`;

const ArtworkArtist = styled.p`
  font-size: 1rem;
  opacity: 0.9;
  margin-bottom: ${props => props.theme.spacing.sm};
`;

const ArtworkDetails = styled.div`
  font-size: 0.9rem;
  opacity: 0.8;
`;

const ActionButtons = styled.div`
  display: flex;
  justify-content: center;
  gap: ${props => props.theme.spacing.xl};
  margin-top: ${props => props.theme.spacing.lg};
`;

const ActionButton = styled.button`
  width: 60px;
  height: 60px;
  border-radius: 50%;
  border: none;
  display: flex;
  align-items: center;
  justify-content: center;
  cursor: pointer;
  transition: all 0.3s ease;
  box-shadow: 0 4px 15px rgba(0, 0, 0, 0.2);
  
  &:hover {
    transform: scale(1.1);
  }
  
  &:active {
    transform: scale(0.95);
  }
  
  &.dislike {
    background: #ef4444;
    color: white;
    border: none;
    
    &:hover {
      background: #dc2626;
      transform: scale(1.1);
    }
  }
  
  &.like {
    background: #10b981;
    color: white;
    border: none;
    
    &:hover {
      background: #059669;
      transform: scale(1.1);
    }
  }
  
  &.info {
    background: white;
    color: #6366f1;
    border: 2px solid #6366f1;
    width: 50px;
    height: 50px;
    
    &:hover {
      background: #6366f1;
      color: white;
    }
  }
`;

const FeedbackOverlay = styled(motion.div)`
  position: absolute;
  top: 50%;
  left: 50%;
  transform: translate(-50%, -50%);
  padding: ${props => props.theme.spacing.lg} ${props => props.theme.spacing.xl};
  border-radius: ${props => props.theme.borderRadius.lg};
  font-weight: bold;
  font-size: 2rem;
  pointer-events: none;
  z-index: 10;
  
  &.like {
    background: rgba(16, 185, 129, 0.95);
    color: white;
  }
  
  &.dislike {
    background: rgba(239, 68, 68, 0.95);
    color: white;
  }
`;

const LoadingState = styled.div`
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  height: 600px;
  color: white;
  font-size: 1.2rem;
`;

const EmptyState = styled.div`
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  height: 400px;
  background: white;
  border-radius: ${props => props.theme.borderRadius.xl};
  padding: ${props => props.theme.spacing['2xl']};
  text-align: center;
  max-width: 400px;
  width: 100%;
`;

const RefreshButton = styled.button`
  background: ${props => props.theme.colors.primary};
  color: white;
  border: none;
  padding: ${props => props.theme.spacing.md} ${props => props.theme.spacing.xl};
  border-radius: ${props => props.theme.borderRadius.lg};
  font-size: 1rem;
  font-weight: 600;
  cursor: pointer;
  display: flex;
  align-items: center;
  gap: ${props => props.theme.spacing.sm};
  margin-top: ${props => props.theme.spacing.lg};
  transition: all 0.3s ease;
  
  &:hover {
    transform: scale(1.05);
    box-shadow: 0 4px 15px rgba(0, 0, 0, 0.2);
  }
`;

const API_BASE_URL = process.env.REACT_APP_API_BASE_URL || 'http://localhost:8000';

const Discover = () => {
  const navigate = useNavigate();
  const [sessionId, setSessionId] = useState(null);
  const [artworks, setArtworks] = useState([]);
  const [currentIndex, setCurrentIndex] = useState(0);
  const [savedCount, setSavedCount] = useState(0);
  const [loading, setLoading] = useState(true);
  const [feedback, setFeedback] = useState(null);
  const [isProcessing, setIsProcessing] = useState(false);
  const [isLoadingMore, setIsLoadingMore] = useState(false);

  useEffect(() => {
    initializeSession();
  }, []);

  const initializeSession = async () => {
    try {
      // Get or create session
      let storedSessionId = localStorage.getItem('discoverySessionId');
      
      if (!storedSessionId) {
        const response = await axios.post(`${API_BASE_URL}/quiz/start`);
        storedSessionId = response.data.session_id;
        localStorage.setItem('discoverySessionId', storedSessionId);
      }
      
      setSessionId(storedSessionId);
      await loadArtworks(storedSessionId);
      await loadSavedCount(storedSessionId);
    } catch (error) {
      console.error('Error initializing session:', error);
    } finally {
      setLoading(false);
    }
  };

  const loadArtworks = async (sessionId, startIndex = 0) => {
    if (isLoadingMore) return; // Prevent multiple simultaneous loads
    
    try {
      setIsLoadingMore(true);
      if (startIndex === 0) setLoading(true);
      
      // Load multiple artworks at once for smooth experience
      const promises = Array(5).fill(null).map((_, index) => 
        axios.get(`${API_BASE_URL}/quiz/pair/${sessionId}`, {
          params: { 
            step: startIndex + index + 1,
            difficulty: 1 // Start with high contrast artworks
          }
        })
      );
      
      const responses = await Promise.all(promises);
      const newArtworks = responses.flatMap(r => r.data.artworks);
      
      // Remove duplicates and mix them up
      const uniqueArtworks = Array.from(
        new Map(newArtworks.map(item => [item.artwork_id, item])).values()
      );
      
      if (startIndex === 0) {
        setArtworks(uniqueArtworks);
      } else {
        setArtworks(prev => [...prev, ...uniqueArtworks]);
      }
    } catch (error) {
      console.error('Error loading artworks:', error);
    } finally {
      setLoading(false);
      setIsLoadingMore(false);
    }
  };

  const loadSavedCount = async (sessionId) => {
    try {
      const response = await axios.get(`${API_BASE_URL}/api/saved-artworks/${sessionId}/count`);
      setSavedCount(response.data.count || 0);
    } catch (error) {
      // API might not exist yet, that's ok
      console.log('Saved count not available');
    }
  };

  const handleVote = async (isLike) => {
    if (!artworks[currentIndex] || !sessionId || isProcessing) return;
    
    setIsProcessing(true);
    const artwork = artworks[currentIndex];
    setFeedback(isLike ? 'like' : 'dislike');
    
    try {
      // Record preference
      await axios.post(`${API_BASE_URL}/quiz/preference`, {
        session_id: sessionId,
        artwork_id: artwork.artwork_id,
        preference_type: isLike ? 'preferred' : 'rejected',
        step: currentIndex + 1
      });
      
      if (isLike) {
        // Save to liked artworks
        await axios.post(`${API_BASE_URL}/api/saved-artworks`, {
          session_id: sessionId,
          artwork_id: artwork.artwork_id,
          artwork_data: artwork
        });
        setSavedCount(prev => prev + 1);
      }
      
      // Move to next artwork after animation
      setTimeout(() => {
        setCurrentIndex(prev => prev + 1);
        setFeedback(null);
        setIsProcessing(false);
        
        // Load more artworks when running low
        if (currentIndex >= artworks.length - 3 && sessionId && !isLoadingMore) {
          loadArtworks(sessionId, artworks.length);
        }
      }, 600);
      
    } catch (error) {
      console.error('Error recording preference:', error);
      setIsProcessing(false);
      setFeedback(null);
    }
  };


  const handleInfoClick = () => {
    const artwork = artworks[currentIndex];
    if (artwork) {
      navigate(`/artwork/${artwork.artwork_id}`, { 
        state: { artwork, sessionId } 
      });
    }
  };

  const handleSavedClick = () => {
    navigate(`/saved/${sessionId}`);
  };

  const currentArtwork = artworks[currentIndex];

  if (loading && artworks.length === 0) {
    return (
      <Container>
        <LoadingState>
          <div>Loading amazing artworks...</div>
        </LoadingState>
      </Container>
    );
  }

  return (
    <Container>
      <Header>
        <Title>Discover Art</Title>
        <SavedCount onClick={handleSavedClick}>
          <Heart size={20} fill="white" /> {savedCount} saved
        </SavedCount>
      </Header>

      {currentArtwork ? (
        <>
          <CardContainer>
            <AnimatePresence mode="wait">
              <Card
                key={currentArtwork.artwork_id}
                initial={{ scale: 0.95, opacity: 0 }}
                animate={{ 
                  scale: feedback ? 0.9 : 1, 
                  opacity: feedback ? 0.5 : 1,
                  y: feedback ? (feedback === 'like' ? -20 : 20) : 0
                }}
                exit={{ opacity: 0, scale: 0.8 }}
                transition={{ type: "spring", stiffness: 300, damping: 25 }}
              >
                <ArtworkImage src={currentArtwork.image_url || '/api/placeholder/400/600'}>
                  <GradientOverlay />
                  <CardInfo>
                    <ArtworkTitle>{currentArtwork.title}</ArtworkTitle>
                    <ArtworkArtist>{currentArtwork.artist || 'Unknown Artist'}</ArtworkArtist>
                    <ArtworkDetails>
                      {currentArtwork.creation_date && `${currentArtwork.creation_date} • `}
                      {currentArtwork.medium}
                    </ArtworkDetails>
                  </CardInfo>
                  
                  {feedback && (
                    <FeedbackOverlay
                      className={feedback}
                      initial={{ scale: 0, opacity: 0 }}
                      animate={{ scale: 1, opacity: 1 }}
                      exit={{ scale: 0, opacity: 0 }}
                    >
                      {feedback === 'like' ? '👍' : '👎'}
                    </FeedbackOverlay>
                  )}
                </ArtworkImage>
              </Card>
            </AnimatePresence>
          </CardContainer>

          <ActionButtons>
            <ActionButton 
              className="dislike" 
              onClick={() => handleVote(false)}
              disabled={isProcessing}
              style={{ opacity: isProcessing ? 0.5 : 1 }}
            >
              <ThumbsDown size={30} />
            </ActionButton>
            <ActionButton className="info" onClick={handleInfoClick}>
              <Info size={24} />
            </ActionButton>
            <ActionButton 
              className="like" 
              onClick={() => handleVote(true)}
              disabled={isProcessing}
              style={{ opacity: isProcessing ? 0.5 : 1 }}
            >
              <ThumbsUp size={30} />
            </ActionButton>
          </ActionButtons>
        </>
      ) : (
        <EmptyState>
          <h2>You've seen all available artworks!</h2>
          <p>Check out your saved artworks or refresh to see more.</p>
          <RefreshButton onClick={() => window.location.reload()}>
            <RefreshCw size={20} />
            Load More Art
          </RefreshButton>
        </EmptyState>
      )}
    </Container>
  );
};

export default Discover;
